"""Native uv wheel builds on Windows x86-64 using clang-cl and LLD."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import zipfile


# Windows itself has these. msvcp140*.dll and vcruntime140*.dll are not among them: they come with the
# Visual C++ Redistributable, and Python brings only the two of vcruntime140.
ALLOWED_WINDOWS_SYSTEM_DLLS = frozenset({
    "advapi32.dll",
    "bcrypt.dll",
    "bcryptprimitives.dll",
    "crypt32.dll",
    "dbghelp.dll",
    "kernel32.dll",
    "ntdll.dll",
    "ole32.dll",
    "rpcrt4.dll",
    "secur32.dll",
    "shell32.dll",
    "ucrtbase.dll",
    "user32.dll",
    "ws2_32.dll",
})


def validate_pythons(pythons, only):
    expected = {f"cp3{minor}-win_amd64" for minor in range(11, 16)}
    if only:
        if only not in expected:
            raise ValueError(f"unsupported native wheel identifier: {only}")
        expected = {only}
    selected = {}
    for python in pythons:
        if not python.is_file() or not os.access(python, os.X_OK):
            raise ValueError(f"expected an executable Python: {python}")
        info = json.loads(subprocess.check_output([
            "uv", "run", "--no-project", "--python", str(python.absolute()), "python", "-I", "-c",
            "import json,platform,sys; print(json.dumps([sys.platform,platform.machine(),list(sys.version_info[:2])]))",
        ], text=True))
        if info[0] != "win32" or str(info[1]).lower() not in {"amd64", "x86_64"}:
            raise ValueError(f"interpreter must be native Windows amd64: {python}: {info}")
        identifier = "cp" + "".join(map(str, info[2])) + "-win_amd64"
        if identifier not in expected or identifier in selected:
            raise ValueError(f"unexpected or duplicate interpreter: {identifier}")
        selected[identifier] = python.absolute()
    if set(selected) != expected:
        raise ValueError(f"missing interpreters: {sorted(expected - selected.keys())}")
    return sorted(selected.items())


def check_pe_objdump(output, *, abi, expect_python):
    if not re.search(r"file format\s+coff-x86-64\b", output, re.IGNORECASE):
        raise ValueError("expected PE32+ x86-64 binary")
    dlls = {match.lower() for match in re.findall(r"^\s*DLL Name:\s*(\S+)", output, re.MULTILINE)}
    if not dlls:
        raise ValueError("no PE DLL imports reported by llvm-objdump")
    expected_python = f"python{abi.removeprefix('cp')}.dll"
    allowed_python = {expected_python, "python3.dll"} if expect_python else set()
    for dll in sorted(dlls):
        if (dll in ALLOWED_WINDOWS_SYSTEM_DLLS
                or dll in allowed_python
                or (dll.startswith(("api-ms-win-", "ext-ms-win-")) and dll.endswith(".dll"))):
            continue
        raise ValueError(f"unexpected PE dependency: {dll}")
    if expect_python and expected_python not in dlls:
        raise ValueError(f"missing expected Python DLL: {expected_python}")
    return sorted(dlls)


def verify_pe_dependencies(wheel, *, abi, objdump):
    results = {}
    with tempfile.TemporaryDirectory(prefix="quixote-pe-") as temporary:
        temp_dir = Path(temporary)
        with zipfile.ZipFile(wheel) as archive:
            names = archive.namelist()
            native_members = [n for n in names if n.startswith("quixote/_native.") and n.endswith(".pyd")]
            if len(native_members) != 1:
                raise ValueError(f"expected one Windows native module in {wheel.name}: {native_members}")
            adbc_member = "quixote/quixote_adbc.dll"
            if adbc_member not in names:
                raise ValueError(f"missing {adbc_member} in {wheel.name}")
            for member, expect_python in [(native_members[0], True), (adbc_member, False)]:
                extracted = temp_dir / Path(member).name
                extracted.write_bytes(archive.read(member))
                output = subprocess.check_output([str(objdump), "-p", str(extracted)], text=True)
                results[member] = check_pe_objdump(output, abi=abi, expect_python=expect_python)
    print("QUIXOTE_WHEEL_PE_DEPS " + json.dumps(dict(wheel=wheel.name, dependencies=results)), flush=True)
    return results


def _find_llvm_tool(root, name):
    found = shutil.which(name)
    if found:
        return Path(found).resolve()
    candidate = root / "prefix/llvm/bin" / f"{name}.exe"
    if candidate.is_file():
        return candidate.resolve()
    raise ValueError(f"missing {name}; install LLVM clang-cl toolchain first")


def build(root, sdist, output, pythons, only, ccache):
    from qualify_install import extract_source
    from workspace import CCACHE_MAX_SIZE, check
    from wheel_manifest import capture_artifacts

    selected = validate_pythons(pythons, only)
    _find_llvm_tool(root, "clang-cl")
    objdump = _find_llvm_tool(root, "llvm-objdump")
    output.mkdir(parents=True, exist_ok=True)
    work = root / "build/release/native"
    parent = work / "source"
    if not parent.exists():
        parent.mkdir(parents=True)
        source = extract_source(sdist, parent)
    else:
        source, = parent.iterdir()
        with tarfile.open(sdist) as archive:
            for member in archive.getmembers():
                if member.isfile():
                    path = source / Path(member.name).relative_to(source.name)
                    if (not path.is_file()
                            or hashlib.sha256(path.read_bytes()).digest()
                            != hashlib.sha256(archive.extractfile(member).read()).digest()):
                        raise ValueError(f"existing native source differs: {path}")
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    env.update(
        CMAKE_GENERATOR="Ninja",
        CMAKE_BUILD_PARALLEL_LEVEL="4",
        CCACHE_MAXSIZE=CCACHE_MAX_SIZE,
        CCACHE_COMPILERCHECK="content",
        CCACHE_BASEDIR=str(source),
        CMAKE_C_COMPILER_LAUNCHER=ccache.as_posix(),
        CMAKE_CXX_COMPILER_LAUNCHER=ccache.as_posix(),
    )

    def run(*command, cwd=work):
        check(root)
        print(json.dumps([str(part) for part in command]), flush=True)
        subprocess.run([str(part) for part in command], cwd=cwd, env=env, check=True, text=True)

    for identifier, python in selected:
        abi = identifier.split("-", 1)[0]
        raw = work / "raw" / identifier
        raw.mkdir(parents=True, exist_ok=True)
        build_dir = source / "build/wheel/portable"
        run("uv", "build", source, "--wheel", "--python", python, "--out-dir", raw,
            "--no-create-gitignore",
            "--config-setting", f"build-dir={build_dir.as_posix()}",
            "--config-setting", "cmake.args=-G;Ninja;--fresh")
        wheel, = raw.glob("*.whl")
        if not wheel.name.endswith(f"-{abi}-{abi}-win_amd64.whl"):
            raise ValueError(f"unexpected Windows wheel filename: {wheel.name}")
        capture_artifacts(output / "evidence", wheel, build_dir, outcome="built")
        verify_pe_dependencies(wheel, abi=abi, objdump=objdump)
        canonical = output / wheel.name
        shutil.copy2(wheel, canonical)
        with tempfile.TemporaryDirectory(prefix=identifier + "-", dir=work) as temporary:
            test = Path(temporary)
            venv = test / "venv"
            run("uv", "venv", venv, "--python", python)
            interpreter = venv / "Scripts/python.exe"
            run("uv", "pip", "install", "--python", interpreter, canonical)
            run("uv", "run", "--no-project", "--python", interpreter, "python", "-I",
                source / "tests/wheel/run.py", "--wheel", canonical,
                "--artifacts", output / "evidence", cwd=test)
        wheel.unlink()
        raw.rmdir()

"""Native uv wheel builds without installing system framework Pythons."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib


def validate_pythons(pythons, only):
    expected = {f"cp3{minor}-macosx_arm64" for minor in range(11, 16)}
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
        if info[:2] != ["darwin", "arm64"]:
            raise ValueError(f"interpreter must be native macOS arm64: {python}: {info}")
        identifier = "cp" + "".join(map(str, info[2])) + "-macosx_arm64"
        if identifier not in expected or identifier in selected:
            raise ValueError(f"unexpected or duplicate interpreter: {identifier}")
        selected[identifier] = python.absolute()
    if set(selected) != expected:
        raise ValueError(f"missing interpreters: {sorted(expected - selected.keys())}")
    return sorted(selected.items())


def build(root, sdist, output, pythons, only, ccache):
    from qualify_install import extract_source
    from workspace import CCACHE_MAX_SIZE, check
    from wheel_manifest import capture_artifacts

    selected = validate_pythons(pythons, only)
    repair = shutil.which("delocate-wheel")
    if not repair:
        raise ValueError("install the locked release dependency group with uv")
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
                    if not path.is_file() or hashlib.sha256(path.read_bytes()).digest() != hashlib.sha256(archive.extractfile(member).read()).digest():
                        raise ValueError(f"existing native source differs: {path}")
    env = {k: v for k, v in os.environ.items()
           if k != "PYTHONPATH" and not k.startswith(("DYLD_", "LD_"))}
    target = tomllib.loads((root / "pyproject.toml").read_text())["tool"]["cibuildwheel"]["macos"]["environment"]["MACOSX_DEPLOYMENT_TARGET"]
    env.update(MACOSX_DEPLOYMENT_TARGET=target, ARCHFLAGS="-arch arm64",
               CMAKE_BUILD_PARALLEL_LEVEL="4", CCACHE_MAXSIZE=CCACHE_MAX_SIZE,
               CCACHE_COMPILERCHECK="content", CCACHE_BASEDIR=str(source),
               CMAKE_C_COMPILER_LAUNCHER=str(ccache), CMAKE_CXX_COMPILER_LAUNCHER=str(ccache),
               CC="/usr/bin/clang", CXX="/usr/bin/clang++", LDFLAGS="-Wl,-S")

    def run(*command, cwd=work, input=None):
        check(root)
        print(json.dumps([str(part) for part in command]), flush=True)
        subprocess.run([str(part) for part in command], cwd=cwd, env=env, check=True,
                       input=input, text=True)

    # libc++ omits PMR's availability annotation; a successful link is insufficient.
    run(env["CXX"], "-std=c++20", "-fsyntax-only", "-x", "c++", "-",
        f"-mmacosx-version-min={target}", input=(
            "#include <memory_resource>\n#if !_LIBCPP_AVAILABILITY_HAS_PMR\n"
            "#error PMR runtime unavailable at selected deployment target\n#endif\n"))

    for identifier, python in selected:
        raw = work / "raw" / identifier
        raw.mkdir(parents=True, exist_ok=True)
        run("uv", "build", source, "--wheel", "--python", python, "--out-dir", raw,
            "--no-create-gitignore",
            "--config-setting", f"build-dir={source / 'build/wheel/portable'}",
            "--config-setting", "cmake.args=--fresh")
        wheel, = raw.glob("*.whl")
        capture_artifacts(output / "evidence", wheel, source / "build/wheel/portable", outcome="built")
        run(repair, "--require-archs", "arm64", "--require-target-macos-version", target,
            "-w", output, wheel)
        repaired, = output.glob(f"*-{identifier.split('-')[0]}-*-macosx_*_arm64.whl")
        with tempfile.TemporaryDirectory(prefix=identifier + "-", dir=work) as temporary:
            test = Path(temporary)
            venv = test / "venv"
            run("uv", "venv", venv, "--python", python)
            interpreter = venv / "bin/python"
            run("uv", "pip", "install", "--python", interpreter, repaired)
            run("uv", "run", "--no-project", "--python", interpreter, "python", "-I",
                source / "tests/wheel/run.py", "--wheel", repaired,
                "--artifacts", output / "evidence", cwd=test)
        wheel.unlink()
        raw.rmdir()

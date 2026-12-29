#!/usr/bin/env -S uv run --no-sync python
"""Qualify installed artifacts on Linux and macOS."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
from compression import zstd as archive_zstd

from workspace import CCACHE_MAX_SIZE, check

ROOT = Path(__file__).resolve().parents[1]
MACOS = sys.platform == "darwin"
SHARED_SUFFIX = ".dylib" if MACOS else ".so"
TBB_LIBRARY = "libtbb.12.dylib" if MACOS else "libtbb.so.12"
LOADER_PATH = "DYLD_LIBRARY_PATH" if MACOS else "LD_LIBRARY_PATH"
PRELOAD = "DYLD_INSERT_LIBRARIES" if MACOS else "LD_PRELOAD"


def extract_source(sdist, destination):
    with tarfile.open(sdist) as archive:
        for member in archive.getmembers():
            parts = Path(member.name).parts
            if len(parts) > 1 and parts[1] in {"build", "prefix", "dist", ".venv", ".git"}:
                raise RuntimeError(f"source archive contains local build state: {member.name}")
        archive.extractall(destination, filter="data")
    source = next(destination.iterdir())
    # Reproducible sdist timestamps must not hide changes from a reused Ninja tree.
    for path in source.rglob('*'):
        if path.is_file() and not path.is_symlink():
            path.touch()
    return source


def write_sdk_inventory(prefix, destination):
    files = {path.relative_to(prefix).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
             for path in sorted(prefix.rglob('*')) if path.is_file()}
    if not files:
        raise ValueError(f"empty installed SDK: {prefix}")
    with destination.open('x') as output:
        json.dump({'files': files}, output, indent=2)
        output.write('\n')


def seal_native_tests(build, destination, *, ctest="ctest", retain_executables=False):
    """Record a passing suite, retaining consumers, fixtures and special images."""
    catalog = json.loads(subprocess.check_output(
        [ctest, "--test-dir", str(build), "--show-only=json-v1"], text=True))
    paths = {Path(arg) for test in catalog["tests"] for arg in test["command"]
             if Path(arg).is_relative_to(build) and Path(arg).is_file()}
    paths.update(path for path in build.rglob('*')
                 if path.suffix in ('.so', '.dylib') and path.is_file() and not path.is_symlink())
    special = set()
    for test in catalog['tests']:
        labels = [label for prop in test.get('properties', []) if prop['name'] == 'LABELS'
                  for label in prop['value']]
        if any(word in text.lower() for text in [test['name'], *labels]
               for word in ('calibrat', 'control', 'benchmark', 'probe')):
            special.update(Path(arg) for arg in test['command'])
    retained = {path for path in paths if retain_executables or path in special or
                path.is_relative_to(build / 'tests/consumer') or
                path.suffix in ('.so', '.dylib') or not os.access(path, os.X_OK)}
    retired = {str(path.relative_to(build)): {
        'sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'size': path.stat().st_size}
        for path in paths - retained}
    members = {str(path.relative_to(build)): hashlib.sha256(path.read_bytes()).hexdigest()
               for path in retained}
    archive = destination.with_suffix('.tar.zst')
    with archive_zstd.open(archive, 'xb', level=3) as output:
        with tarfile.open(fileobj=output, mode='w|') as tar:
            for path in sorted(retained):
                tar.add(path, arcname=str(path.relative_to(build)), recursive=False)
    actual = {}
    with archive_zstd.open(archive, 'rb') as source:
        with tarfile.open(fileobj=source, mode='r|') as tar:
            for member in tar:
                assert member.isfile() and member.name not in actual
                actual[member.name] = hashlib.sha256(tar.extractfile(member).read()).hexdigest()
    if actual != members:
        raise RuntimeError("native executable archive verification failed")
    destination.with_suffix('.json').write_text(json.dumps(
        dict(tests=catalog, members=members, retired_images=retired,
             archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest()), indent=2) + '\n')


def python_command(interpreter, *args):
    # Select the installed-wheel environment without discovering this checkout.
    return ["uv", "run", "--no-project", "--python", interpreter, "python", *args]


# A local package has no hash, and an install with --require-hashes refuses it. The docs group has one, which no check needs.
EXPORT_REQUIREMENTS = ["uv", "export", "--frozen", "--all-groups", "--no-group", "docs", "--no-emit-project", "--format", "requirements.txt"]


def stage_python_tests(source, destination, extra_tests=()):
    shutil.copytree(source, destination, ignore=shutil.ignore_patterns("__pycache__"))
    for test in extra_tests:
        target = destination / test.name
        if target.exists():
            raise FileExistsError(target)
        shutil.copy2(test, target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arrow-prefix", type=Path,
                        help="Enable optional Arrow/Parquet reference qualification")
    parser.add_argument("--tbb-prefix", type=Path)
    parser.add_argument("--tbb-alternative-library", type=Path)
    parser.add_argument("--parquet", action="store_true")
    parser.add_argument("--python", type=Path, default=Path(sys.executable),
                        help="Runtime interpreter to qualify; the driver still runs on Python 3.14")
    parser.add_argument("--work-dir", type=Path, help="Directory for qualification artifacts")
    parser.add_argument("--native-build-dir", type=Path, help="Reuse an existing native CMake build directory")
    parser.add_argument("--wheel-build-dir", type=Path, help="Reuse an existing wheel CMake build directory")
    parser.add_argument("--native-only", action="store_true", help="Run native packages and consumers only")
    parser.add_argument("--extra-python-test", type=Path, action="append", default=[],
                        help="Additional Python test file to run from the qualification output")
    parser.add_argument("--workspace-build-directory", type=Path, default=ROOT / "build",
                        help="Shared directory covered by the build budget")
    parser.add_argument("--build-timeout", type=int, default=1200,
                        help="Seconds allowed for each build and each run of a whole test suite (default: 1200)")
    args = parser.parse_args()
    # Preserve a venv's path: resolving its symlink loses installed build tools.
    python = args.python.absolute()
    if not python.is_file() or not os.access(python, os.X_OK):
        parser.error(f"Python interpreter is not executable: {python}")
    if args.build_timeout <= 0:
        parser.error("build-timeout must be positive")
    if bool(args.tbb_prefix) != bool(args.tbb_alternative_library):
        parser.error("TBB qualification requires both --tbb-prefix and --tbb-alternative-library")
    sdk = args.arrow_prefix.resolve() if args.arrow_prefix else None
    if sdk and not (sdk / "lib/cmake/Arrow/ArrowConfig.cmake").is_file():
        parser.error(f"Arrow reference SDK is missing ArrowConfig.cmake: {sdk}")
    tbb = args.tbb_prefix.resolve() if args.tbb_prefix else None
    alternative = args.tbb_alternative_library.resolve() if tbb else None
    if tbb and (tbb / f"lib/{TBB_LIBRARY}").read_bytes() == alternative.read_bytes():
        parser.error("the alternative TBB library must be a different binary")
    build_directory = args.workspace_build_directory.resolve()
    check(ROOT, build_directory=build_directory)
    for cache in (args.native_build_dir, args.wheel_build_dir):
        if cache and not cache.resolve().is_relative_to(build_directory):
            parser.error("build directories must be inside workspace-build-directory")
    ccache = shutil.which("ccache") or str(ROOT / "prefix/ccache/ccache")
    if not os.access(ccache, os.X_OK):
        parser.error("install ccache locally; see docs/development.md")
    linker_options = [f"-DCMAKE_{kind}_LINKER_FLAGS=-Wl,-S"
                      for kind in ("EXE", "SHARED", "MODULE")] if MACOS else []
    if not MACOS:
        mold = Path(shutil.which("ld.mold") or ROOT / "prefix/mold/bin/ld.mold")
        if not os.access(mold, os.X_OK):
            parser.error("install mold locally or add it to PATH; see docs/development.md")
        linker_options = [f"-DCMAKE_{kind}_LINKER_FLAGS=-B{mold.parent} -fuse-ld=mold -Wl,--strip-debug"
                          for kind in ("EXE", "SHARED", "MODULE")]
    if args.work_dir:
        work = args.work_dir.resolve()
        if not work.is_relative_to(build_directory):
            parser.error("work-dir must be inside workspace-build-directory")
        if work.exists() and any(path.name not in ('sdk-build', 'wheel-build')
                                 or not path.is_dir() or path.is_symlink()
                                 for path in work.iterdir()):
            parser.error("work-dir may contain only sdk-build and wheel-build caches")
        work.mkdir(parents=True, exist_ok=True)
    else:
        build_directory.mkdir(parents=True, exist_ok=True)
        work = Path(tempfile.mkdtemp(prefix="qualify-install-", dir=build_directory))
    logs = work / "logs"
    logs.mkdir()
    test_dir = work / "python-tests"
    if not args.native_only:
        stage_python_tests(ROOT / "tests/python", test_dir, args.extra_python_test)
    print(work, flush=True)
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    # Developer CMake guards must reuse the driver's uv environment when the
    # source is an extracted sdist rather than a checkout with its own .venv.
    env["UV_PROJECT_ENVIRONMENT"] = sys.prefix
    for language in ("C", "CXX"):
        env.setdefault(f"CMAKE_{language}_COMPILER_LAUNCHER",
                       f"{ccache};max_size={CCACHE_MAX_SIZE};compiler_check=content")
    if sdk:
        env["QUIXOTE_ARROW_PREFIX"] = str(sdk)
    if tbb:
        env["QUIXOTE_TBB_PREFIX"] = str(tbb)
    loaded_probe = ("import runpy\nloaded_libraries = runpy.run_path(" +
                    repr(str(ROOT / "scripts/loaded_libraries.py")) + ")[\"loaded_libraries\"]\n")

    def run(name, command, cwd=ROOT, extra_env=None):
        check(ROOT, build_directory=build_directory)
        command = [str(arg) for arg in command]
        if MACOS and command[:2] == ["uv", "run"]:
            # The signed uv executable drops inherited DYLD variables on startup.
            # Let uv set them for its child after startup instead.
            loader = {key: value for key, value in (extra_env or {}).items()
                      if key.startswith("DYLD_")}
            if loader:
                dotenv = logs / f"{name}.env"
                dotenv.write_text("".join(f"{key}={json.dumps(value)}\n"
                                          for key, value in loader.items()))
                command[2:2] = ["--env-file", str(dotenv)]
        # The whole Python suite takes seven to nine minutes on the machines of CI, so it gets as long as a build, and so do
        # the native tests.
        slow = command[:2] in (["cmake", "--build"], ["uv", "build"]) or "pytest" in command or command[0] == "ctest"
        with (logs / f"{name}.log").open("w") as log:
            log.write(json.dumps(command) + "\n")
            log.flush()
            subprocess.run(command, cwd=cwd, env=env | (extra_env or {}),
                           stdout=log, stderr=subprocess.STDOUT, check=True,
                           timeout=args.build_timeout if slow else 300)
        print(name, "passed", flush=True)

    run("compiler-cache", [ccache, "--version"])
    fixtures = work / "consumer-source"
    shutil.copytree(ROOT / "tests/consumer", fixtures / "consumer")
    shutil.copytree(ROOT / "tests/fixtures", fixtures / "fixtures")
    (fixtures / "support").mkdir()
    for header in ("check.h", "c_platform.h"):
        shutil.copy2(ROOT / "tests/support" / header, fixtures / "support" / header)
    relocated = {}
    sdk_build = args.native_build_dir.resolve() if args.native_build_dir else work / "sdk-build"
    presets = ["dev"] + (["arrow"] if sdk else []) + (["tbb"] if tbb else [])
    if args.parquet:
        presets.append("parquet")
    for preset in presets:
        configure = ["cmake", "--fresh", "--preset", preset, "-B", sdk_build,
                     f"-DPython_EXECUTABLE={python}",
                     "-DCMAKE_C_FLAGS_RELWITHDEBINFO=-O2 -g0 -DNDEBUG",
                     "-DCMAKE_CXX_FLAGS_RELWITHDEBINFO=-O2 -g0 -DNDEBUG",
                     f"-DQUIXOTE_WORKSPACE_BUILD_DIRECTORY={build_directory}",
                     "-DQUIXOTE_BUILD_BENCHMARKS=OFF",
                     "-DQUIXOTE_CONSUMER_ARROW=OFF", "-DQUIXOTE_CONSUMER_TBB=OFF",
                     "-DQUIXOTE_CONSUMER_HOST_PARQUET=OFF",
                     f"-DQUIXOTE_CONSUMER_PARQUET={'ON' if preset == 'parquet' else 'OFF'}",
                     f"-DQUIXOTE_BUILD_ARROW_ADAPTER={'ON' if sdk and preset in ('arrow', 'tbb') else 'OFF'}",
                     f"-DQUIXOTE_TEST_ARROW_REFERENCE={'ON' if sdk else 'OFF'}",
                     f"-DCMAKE_DISABLE_FIND_PACKAGE_Arrow={'OFF' if sdk else 'ON'}",
                     f"-DCMAKE_DISABLE_FIND_PACKAGE_Parquet={'OFF' if sdk else 'ON'}",
                     "-DCMAKE_DISABLE_FIND_PACKAGE_zstd=ON",
                     f"-DQUIXOTE_BUILD_TBB={'ON' if preset == 'tbb' or (preset == 'parquet' and tbb) else 'OFF'}",
                     f"-DQUIXOTE_BUILD_PARQUET={'ON' if preset == 'parquet' else 'OFF'}"]
        if preset == "tbb" and sdk:
            configure += ["-DQUIXOTE_BUILD_ARROW_ADAPTER=ON", f"-DArrow_DIR={sdk / 'lib/cmake/Arrow'}"]
        if preset == "parquet":
            configure += [f"-DQUIXOTE_BUILD_TBB={'ON' if tbb else 'OFF'}",
                          "-DCMAKE_DISABLE_FIND_PACKAGE_Thrift=ON",
                          "-DCMAKE_DISABLE_FIND_PACKAGE_Boost=ON"]
            if sdk:
                configure += [f"-DCMAKE_PREFIX_PATH={sdk}"]
            if tbb:
                configure += [f"-DTBB_DIR={tbb / 'lib/cmake/TBB'}"]
        run(f"{preset}-configure", configure + linker_options)
        run(f"{preset}-build", ["cmake", "--build", sdk_build])
        run(f"{preset}-test", ["ctest", "--test-dir", sdk_build, "--parallel", str(os.process_cpu_count() or 1), "--output-on-failure"])
        seal_native_tests(sdk_build, work / f"native-{preset}")
        original = work / f"install-{preset}"
        run(f"{preset}-install", ["cmake", "--install", sdk_build,
                                  "--prefix", original, "--component", "Development"])
        write_sdk_inventory(original, work / f"installed-{preset}.json")
        prefix = work / f"relocated-{preset}"
        original.rename(prefix)
        relocated[preset] = prefix

    consumers = [("core", relocated["dev"], False, False, False)]
    if sdk:
        consumers += [("arrow", relocated["arrow"], True, False, False),
                      ("adapter-core-only", relocated["arrow"], False, False, False)]
    if tbb:
        consumers += [("tbb", relocated["tbb"], bool(sdk), True, False),
                      ("tbb-core-only", relocated["tbb"], False, False, False)]
    if args.parquet:
        consumers += [("parquet", relocated["parquet"], False, False, True),
                      ("parquet-core-only", relocated["parquet"], False, False, False)]
        if sdk:
            consumers += [("parquet-host", relocated["parquet"], False, False, True)]
        if tbb:
            consumers += [("parquet-tbb", relocated["parquet"], False, True, True)]
    for name, prefix, adapter, with_tbb, with_parquet in consumers:
        build = work / f"consumer-{name}"
        configure = ["cmake", "-S", fixtures / "consumer", "-B", build, "-G", "Ninja",
                     f"-DCMAKE_PREFIX_PATH={prefix}", "-DCMAKE_FIND_USE_PACKAGE_REGISTRY=OFF",
                     "-DCMAKE_FIND_USE_SYSTEM_PACKAGE_REGISTRY=OFF"]
        host_parquet = name == "parquet-host"
        if adapter or host_parquet:
            configure += [f"-DQUIXOTE_CONSUMER_ARROW={'ON' if adapter else 'OFF'}",
                          f"-DArrow_DIR={sdk / 'lib/cmake/Arrow'}"]
        else:
            configure += ["-DCMAKE_DISABLE_FIND_PACKAGE_Arrow=ON"]
        if with_parquet:
            configure += ["-DQUIXOTE_CONSUMER_PARQUET=ON",
                          "-DCMAKE_DISABLE_FIND_PACKAGE_Thrift=ON",
                          "-DCMAKE_DISABLE_FIND_PACKAGE_Boost=ON",
                          "-DCMAKE_DISABLE_FIND_PACKAGE_zstd=ON"]
        if host_parquet:
            configure += ["-DQUIXOTE_CONSUMER_HOST_PARQUET=ON", f"-DParquet_DIR={sdk / 'lib/cmake/Parquet'}"]
        else:
            configure += ["-DCMAKE_DISABLE_FIND_PACKAGE_Parquet=ON"]
        if with_tbb:
            configure += ["-DQUIXOTE_CONSUMER_TBB=ON", f"-DTBB_DIR={tbb / 'lib/cmake/TBB'}"]
        else:
            configure += ["-DCMAKE_DISABLE_FIND_PACKAGE_TBB=ON"]
        run(f"{name}-consumer-configure", configure + linker_options)
        run(f"{name}-consumer-build", ["cmake", "--build", build])
        run(f"{name}-consumer-test", ["ctest", "--test-dir", build, "--output-on-failure"],
            extra_env={LOADER_PATH: str(sdk / "lib")} if host_parquet else None)
        seal_native_tests(build, work / f"native-consumer-{name}", retain_executables=True)

    if args.native_only:
        print("NATIVE_QUALIFIED", work, flush=True)
        return

    run("distribution", ["uv", "build", "--sdist", "--no-build-isolation",
                         "--python", python, "--out-dir", work / "dist"])
    sdist = next((work / "dist").glob("*.tar.gz"))
    extracted = work / "source-archive"
    source = extract_source(sdist, extracted)
    wheel_build = args.wheel_build_dir.resolve() if args.wheel_build_dir else work / "wheel-build"
    wheel_args = ["-C", f"build-dir={wheel_build}",
                  "-C", "cmake.args=--fresh",
                  "-C", "cmake.define.QUIXOTE_BUILD_ARROW_ADAPTER=OFF"]
    for option in linker_options:
        wheel_args += ["-C", "cmake.define." + option.removeprefix("-D")]
    run("sdist-wheel", ["uv", "build", source, "--wheel", "--no-build-isolation",
                         "--python", python, "--out-dir", work / "rebuilt", *wheel_args,
                         "-C", "cmake.define.QUIXOTE_BUILD_TBB=OFF"], cwd=source)
    wheel = next((work / "rebuilt").glob("*.whl"))
    bare = work / "bare"
    run("bare-venv", ["uv", "venv", bare, "--python", python])
    run("bare-install", ["uv", "pip", "install", "--python", bare / "bin/python", "--no-deps", wheel])
    run("bare-runtime", [*python_command(bare / "bin/python"), "-I", "-c", '''
import quixote as qe
print(qe.__file__)
with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="1 MiB") as runtime:
    with qe.Session(runtime, query_memory_limit="512 KiB"):
        assert runtime.stats()["active_reserved_bytes"] == 0
try:
    qe.Runtime(memory_limit=0)
except ValueError:
    pass
else:
    raise AssertionError("invalid budget accepted")
print("RUNTIME_AND_VALIDATION_OK")
'''], cwd=work)
    run("bare-parquet", [*python_command(bare / "bin/python"), "-I",
        test_dir / "standalone_parquet.py", fixtures / "consumer/numeric.parquet"], cwd=work)
    run("locked-requirements", [*EXPORT_REQUIREMENTS, "--output-file", work / "requirements.txt"])
    interop = work / "interop"
    run("interop-venv", ["uv", "venv", interop, "--python", python])
    run("interop-dependencies", ["uv", "pip", "sync", "--python", interop / "bin/python",
                                  "--require-hashes", work / "requirements.txt"])
    run("interop-install", ["uv", "pip", "install", "--python", interop / "bin/python", "--no-deps", wheel])
    shutil.copytree(ROOT / "tests/fixtures", work / "fixtures")
    shutil.copytree(ROOT / "tests/sql_templates", work / "sql_templates")  # Some tests run the queries of a template.
    shutil.copytree(ROOT / "examples", work / "examples")
    run("installed-python", [*python_command(interop / "bin/python"), "-I", "-m", "pytest", test_dir, "-q"], cwd=work,
        extra_env={"QUIXOTE_TEST_EXTENSION_DIR": str(sdk_build), "QUIXOTE_TEST_PARQUET": "1"})
    run("installed-location", [*python_command(interop / "bin/python"), "-I", "-c",
        "import quixote, quixote._native; print(quixote.__file__); print(quixote._native.__file__)"], cwd=work)

    extension = next(bare.glob("lib/python*/site-packages/quixote/_native*.so"))
    binaries = {"core": work / "consumer-core/query_consumer", "wheel": extension}
    if sdk:
        binaries["adapter"] = work / "consumer-arrow/arrow_query"
    extra_artifacts = []
    binary_env = {}
    if tbb:
        run("tbb-wheel", ["uv", "build", source, "--wheel", "--no-build-isolation",
            "--python", python, "--out-dir", work / "tbb-dist",
            "-C", "cmake.define.QUIXOTE_BUILD_TBB=ON", "-C", f"cmake.define.TBB_DIR={tbb / 'lib/cmake/TBB'}",
            *wheel_args, "-C", "cmake.define.QUIXOTE_BUILD_PARQUET=OFF"], cwd=source)
        tbb_wheel = next((work / "tbb-dist").glob("*.whl"))
        tbb_env = work / "tbb-interop"
        run("tbb-venv", ["uv", "venv", tbb_env, "--python", python])
        run("tbb-dependencies", ["uv", "pip", "sync", "--python", tbb_env / "bin/python",
            "--require-hashes", work / "requirements.txt"])
        run("tbb-install", ["uv", "pip", "install", "--python", tbb_env / "bin/python", "--no-deps", tbb_wheel])
        # Expose only TBB: a development SDK may also contain a different
        # libarrow with the same SONAME as PyArrow's bundled library.
        runtime_dir = work / "tbb-runtime"
        runtime_dir.mkdir()
        (runtime_dir / TBB_LIBRARY).symlink_to((tbb / f"lib/{TBB_LIBRARY}").resolve())
        selected = {"QUIXOTE_TEST_CPU_EXECUTOR": "tbb",
                    "QUIXOTE_TEST_EXTENSION_DIR": str(sdk_build),
                    LOADER_PATH: str(runtime_dir)}
        run("tbb-installed-python", [*python_command(tbb_env / "bin/python"), "-I", "-m", "pytest", test_dir, "-q"],
            cwd=work, extra_env=selected)
        probe = loaded_probe + '''
import ctypes, json, pathlib, sys
import quixote as qe
with qe.Runtime(cpu_executor="tbb"):
    paths = {str(pathlib.Path(path).resolve()) for path in loaded_libraries()
             if pathlib.Path(path).name.startswith("libtbb.")}
    assert paths == {str(pathlib.Path(sys.argv[1]).resolve())}, paths
    library = ctypes.CDLL(next(iter(paths)))
    library.TBB_runtime_version.restype = ctypes.c_char_p
    print(json.dumps({"loaded": sorted(paths), "version": library.TBB_runtime_version().decode(),
                      "interface": library.TBB_runtime_interface_version(), "extension": qe.__file__}))
'''
        run("tbb-loaded-runtime", [*python_command(tbb_env / "bin/python"), "-I", "-c", probe, tbb / f"lib/{TBB_LIBRARY}"],
            cwd=work, extra_env=selected)
        preloaded = selected | {PRELOAD: str(alternative)}
        if MACOS:
            preloaded[LOADER_PATH] = str(alternative.parent)
        run("tbb-preloaded-runtime", [*python_command(tbb_env / "bin/python"), "-I", "-c", probe, alternative],
            cwd=work, extra_env=preloaded)
        run("tbb-preloaded-python", [*python_command(tbb_env / "bin/python"), "-I", "-m", "pytest", test_dir, "-q"],
            cwd=work, extra_env=preloaded)
        if MACOS:
            # CTest is also signed and drops DYLD variables. Use its actual
            # consumer commands, with uv setting the loader environment afterward.
            run("tbb-native-commands", ["ctest", "--test-dir", work / "consumer-tbb", "--show-only=json-v1"])
            commands = json.loads((logs / "tbb-native-commands.log").read_text().split("\n", 1)[1])
            for test in commands["tests"]:
                name = "tbb-preloaded-native-" + test["name"]
                run(name, ["uv", "run", "--no-project", *test["command"]],
                    cwd=work / "consumer-tbb", extra_env=preloaded | {"DYLD_PRINT_LIBRARIES": "1"})
                if test["name"] in {"query_consumer", "arrow_query"}:
                    loaded = [line for line in (logs / f"{name}.log").read_text().splitlines()
                              if "libtbb." in line and line.startswith("dyld[")]
                    if not loaded or any(str(alternative) not in line for line in loaded):
                        raise RuntimeError(f"{name} did not load the alternative TBB runtime: {loaded}")
        else:
            run("tbb-preloaded-native", ["ctest", "--test-dir", work / "consumer-tbb", "--output-on-failure"],
                extra_env=preloaded)
        binaries.update({"tbb-consumer": work / "consumer-tbb/query_consumer",
                         "tbb-wheel": next(tbb_env.glob("lib/python*/site-packages/quixote/_native*.so")),
                         "tbb-core-only": work / "consumer-tbb-core-only/query_consumer"})
        if sdk:
            binaries["tbb-adapter"] = work / "consumer-tbb/arrow_query"
        extra_artifacts = [tbb_wheel, tbb / f"lib/{TBB_LIBRARY}", alternative]
    if args.parquet:
        for backend in (["plain", "tbb"] if tbb else ["plain"]):
            name = f"parquet-{backend}"
            build_args = ["-C", "cmake.define.QUIXOTE_BUILD_PARQUET=ON",
                          "-C", "cmake.define.CMAKE_DISABLE_FIND_PACKAGE_Thrift=ON",
                          "-C", "cmake.define.CMAKE_DISABLE_FIND_PACKAGE_Boost=ON",
                          "-C", "cmake.define.CMAKE_DISABLE_FIND_PACKAGE_Arrow=ON",
                          "-C", "cmake.define.CMAKE_DISABLE_FIND_PACKAGE_Parquet=ON",
                          *wheel_args,
                          "-C", f"cmake.define.QUIXOTE_BUILD_TBB={'ON' if backend == 'tbb' else 'OFF'}"]
            if backend == "tbb":
                build_args += ["-C", "cmake.define.QUIXOTE_BUILD_TBB=ON",
                               "-C", f"cmake.define.TBB_DIR={tbb / 'lib/cmake/TBB'}"]
            run(name + "-wheel", ["uv", "build", source, "--wheel", "--no-build-isolation",
                "--python", python, "--out-dir", work / (name + "-dist"), *build_args], cwd=source)
            parquet_wheel = next((work / (name + "-dist")).glob("*.whl"))
            if backend == "plain":
                isolated = work / "parquet-bare"
                run("parquet-bare-venv", ["uv", "venv", isolated, "--python", python])
                run("parquet-bare-install", ["uv", "pip", "install", "--python", isolated / "bin/python",
                    "--no-deps", parquet_wheel])
                run("parquet-bare-query", [*python_command(isolated / "bin/python"), "-I", "-c", loaded_probe + """
import pathlib, sys
import quixote as qe
with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="4 MiB") as runtime:
    with qe.Session(runtime, query_memory_limit="2 MiB") as session:
        query = session.scan_parquet(sys.argv[1]).filter(qe.col("x") < 512)
        assert query.collect(max_contexts=1).num_rows == 2
        assert sum(batch.num_rows for batch in query.stream(max_contexts=1)) == 2
libraries = [pathlib.Path(path).name for path in loaded_libraries()]
assert not any(name.startswith(("libarrow", "libparquet", "libthrift", "libzstd", "libbrotli"))
               for name in libraries), libraries
print("STANDALONE_PARQUET_QUERY_OK")
""", fixtures / "consumer/numeric.parquet"], cwd=work, extra_env={LOADER_PATH: ""})
            parquet_env = work / (name + "-interop")
            run(name + "-venv", ["uv", "venv", parquet_env, "--python", python])
            run(name + "-dependencies", ["uv", "pip", "sync", "--python", parquet_env / "bin/python",
                "--require-hashes", work / "requirements.txt"])
            run(name + "-install", ["uv", "pip", "install", "--python", parquet_env / "bin/python",
                "--no-deps", parquet_wheel])
            # The reader needs no Arrow/Parquet runtime. PyArrow is an optional consumer.
            arrow_runtime = next(parquet_env.glob("lib/python*/site-packages/pyarrow"))
            loader = str(runtime_dir) if backend == "tbb" else ""
            selected = {"QUIXOTE_TEST_PARQUET": "1", LOADER_PATH: loader,
                        "QUIXOTE_TEST_CPU_EXECUTOR": "tbb" if backend == "tbb" else "thread_pool",
                        "QUIXOTE_TEST_EXTENSION_DIR": str(sdk_build)}
            run(name + "-installed-python", [*python_command(parquet_env / "bin/python"), "-I", "-m", "pytest", test_dir, "-q"],
                cwd=work, extra_env=selected)
            run(name + "-q6-example", [*python_command(parquet_env / "bin/python"), "-I",
                work / "examples/tpch/q6.py", work / "fixtures/tpch_q6.parquet",
                "--cpu-executor", selected["QUIXOTE_TEST_CPU_EXECUTOR"]], cwd=work, extra_env=selected)
            run(name + "-loaded-runtime", [*python_command(parquet_env / "bin/python"), "-I", "-c", loaded_probe + '''
import json, pathlib, sys
import quixote, pyarrow.parquet
paths = {str(pathlib.Path(path).resolve()) for path in loaded_libraries()
         if pathlib.Path(path).name.startswith(("libarrow.", "libparquet."))}
expected = pathlib.Path(sys.argv[1]).resolve()
assert len(paths) == 2 and all(pathlib.Path(p).parent == expected for p in paths), paths
print(json.dumps(sorted(paths)))
''', arrow_runtime], cwd=work, extra_env=selected)
            if backend == "tbb":
                run(name + "-preloaded-python", [*python_command(parquet_env / "bin/python"), "-I", "-m", "pytest", test_dir, "-q"],
                    cwd=work, extra_env=selected | {PRELOAD: str(alternative),
                        LOADER_PATH: str(alternative.parent) if MACOS else loader})
            key = name + "-wheel"
            binaries[key] = next(parquet_env.glob("lib/python*/site-packages/quixote/_native*.so"))
            binary_env[key] = {LOADER_PATH: loader}
            extra_artifacts += [parquet_wheel, *arrow_runtime.glob("libarrow.*"),
                                *arrow_runtime.glob("libparquet.*")]
        binaries["parquet-consumer"] = work / "consumer-parquet/parquet_consumer"
        if sdk:
            binaries["parquet-host-first"] = work / "consumer-parquet-host/parquet_host_first"
            binary_env["parquet-host-first"] = {LOADER_PATH: str(sdk / "lib")}
        binaries["parquet-core-only"] = work / "consumer-parquet-core-only/query_consumer"
        if tbb:
            binaries["parquet-tbb-consumer"] = work / "consumer-parquet-tbb/parquet_consumer"
        if sdk:
            extra_artifacts += [sdk / f"lib/libparquet{SHARED_SUFFIX}"]
    parquet_binaries = {"wheel", "parquet-consumer", "parquet-host-first", "parquet-tbb-consumer", "parquet-plain-wheel", "parquet-tbb-wheel"}
    tbb_binaries = {"tbb-consumer", "tbb-adapter", "tbb-wheel", "parquet-tbb-consumer", "parquet-tbb-wheel"}
    arrow_binaries = {"adapter", "tbb-adapter", "parquet-host-first"}
    for name, binary in binaries.items():
        if not MACOS:
            run(f"{name}-elf", ["readelf", "-d", binary])
        loader_env = binary_env.get(name, {LOADER_PATH: str(runtime_dir)} if tbb else {})
        run(f"{name}-dependencies", (["otool", "-L", binary] if MACOS else ["ldd", binary]), extra_env=loader_env)
        dependencies = (logs / f"{name}-dependencies.log").read_text()
        if "not found" in dependencies:
            raise RuntimeError(f"{name} has an unresolved shared dependency")
        forbidden = ["libthrift", "libboost", "libzstd", "libbrotli"]
        if name != "parquet-host-first":
            forbidden.append("libparquet")
        if name not in arrow_binaries:
            forbidden.append("libarrow")
        if name not in tbb_binaries:
            forbidden.append("libtbb")
        # ldd also lists the libraries that Arrow needs. Many builds of Arrow need Zstandard and Brotli,
        # so for a program that links Arrow only its own entries count. otool lists nothing else.
        own = ((logs / f"{name}-elf.log").read_text() if name in arrow_binaries and not MACOS
               else dependencies)
        if any(lib in own for lib in forbidden):
            raise RuntimeError(f"{name} has a forbidden engine dependency")
        if name in tbb_binaries and TBB_LIBRARY not in dependencies:
            raise RuntimeError(f"{name} did not load the shared TBB runtime")
        if name == "parquet-host-first" and ("libparquet" not in dependencies or "libarrow" not in dependencies):
            raise RuntimeError(f"{name} did not load the declared Parquet/Arrow runtime")
        if name in parquet_binaries:
            run(f"{name}-private-symbols", (["dyld_info", "-exports", "-imports", binary]
                                           if MACOS else ["nm", "-D", binary]))
            symbols = (logs / f"{name}-private-symbols.log").read_text()
            if "N6apache6thrift" in symbols or "quixote_thrift" in symbols or "parquet_format" in symbols or " ZSTD_" in symbols or " _ZSTD_" in symbols or "Brotli" in symbols:
                raise RuntimeError(f"{name} exposes or imports private Parquet/Thrift/Zstandard/Brotli symbols")
    run("toolchain", [*python_command(python), "-c", "import platform; print(platform.platform()); print(platform.python_version())"])
    for name, command in [("compiler", ["g++", "--version"]), ("cmake", ["cmake", "--version"]),
                          ("uv", ["uv", "--version"]), ("ninja", ["ninja", "--version"])]:
        run(name, command)
    installed = [path for prefix in relocated.values() for path in prefix.rglob('*')
                 if path.is_file()]
    files = [ROOT / "uv.lock", sdist, wheel, *binaries.values(), *extra_artifacts, *installed]
    if sdk:
        files += [sdk / "include/arrow/c/bridge.h", sdk / f"lib/libarrow{SHARED_SUFFIX}"]
    manifest = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in files}
    (work / "qualified-artifacts.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print("QUALIFIED", work, flush=True)


if __name__ == "__main__":
    main()

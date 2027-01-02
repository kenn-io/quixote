"""Qualify an installed repaired wheel before and after adding Arrow consumers."""
import argparse
import hashlib
from importlib import metadata, util
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]


def run(*command):
    print(json.dumps([str(part) for part in command]), flush=True)
    subprocess.run([str(part) for part in command], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path)
    parser.add_argument("--artifacts", type=Path,
                        default=os.environ.get("QUIXOTE_WHEEL_ARTIFACT_DIR"))
    args = parser.parse_args()
    if args.artifacts and (args.wheel is None or not args.wheel.is_file()):
        parser.error("artifact capture requires an existing --wheel")
    manifest = runpy.run_path(str(ROOT / "scripts/wheel_manifest.py"))
    capture = manifest["capture_artifacts"]
    build = ROOT / "build/wheel/portable"
    if args.artifacts:
        capture(args.artifacts, args.wheel, build, outcome="running")
    native = None
    passed = False
    try:
        loaded = runpy.run_path(str(ROOT / "scripts/loaded_libraries.py"))["loaded_libraries"]
        baseline_libraries = set(loaded())
        import quixote as qe
        import quixote._native as native

        origins = [Path(qe.__file__).resolve(), Path(native.__file__).resolve()]
        if any(path.is_relative_to(ROOT) for path in origins):
            raise RuntimeError("wheel imports from the source checkout")
        if Path.cwd().resolve().is_relative_to(ROOT):
            raise RuntimeError("wheel checks must run outside the source checkout")
        assert qe.__version__ == metadata.version("quixote-engine")
        assert all(util.find_spec(name) is None for name in ["pyarrow", "polars"])
        python = ["uv", "run", "--no-project", "--python", sys.executable, "python", "-I"]
        run(*python, ROOT / "tests/python/standalone_parquet.py", ROOT / "tests/consumer/numeric.parquet")
        run(*python, ROOT / "examples/rows.py")
        # The commands that the installer has made beside this Python. Both are the same one.
        command, second = (Path(sys.executable).with_name(name + (".exe" if sys.platform == "win32" else "")) for name in ("quixote", "quixote-engine"))
        for arguments, code, answer in ((["--format", "jsonl", "SELECT 1 AS a"], 0, '{"a": 1}\n'), (["SELECT a"], 1, ""), (["--no-such-option"], 2, "")):
            for name in (command, second):
                result = subprocess.run([name, *arguments], capture_output=True, text=True)
                assert (result.returncode, result.stdout) == (code, answer) and bool(result.stderr) == bool(code), result
        if sys.platform == "linux":
            run(*python, ROOT / "tests/wheel/start_code.py")
        if sys.platform in ("linux", "darwin"):
            verify_surface = runpy.run_path(str(ROOT / "scripts/check_binary_surface.py"))["verify_binary"]
            verify_surface(Path(native.__file__).resolve())
        dependencies = set(loaded()) - baseline_libraries
        if sys.platform == "win32":
            forbidden = ("arrow", "parquet", "thrift", "zstd", "brotli", "snappy", "lz4", "tbb", "boost",
                         "libarrow", "libparquet", "libthrift", "libzstd", "libbrotli", "libsnappy", "liblz4",
                         "libtbb", "libboost")
            assert not any(Path(path).name.lower().startswith(forbidden) for path in dependencies), dependencies
        else:
            forbidden = ("libarrow", "libparquet", "libthrift", "libzstd", "libbrotli", "libsnappy", "liblz4", "libtbb",
                         "libboost")
            assert not any(Path(path).name.startswith(forbidden) for path in dependencies), dependencies
        print("QUIXOTE_WHEEL_BARE_OK", flush=True)

        run("uv", "export", "--project", ROOT, "--frozen", "--only-group", "wheel-test",
            "--no-emit-project", "--output-file", "requirements.txt")
        run("uv", "pip", "install", "--python", sys.executable, "--require-hashes", "-r", "requirements.txt")
        run(*python, ROOT / "scripts/workspace.py", "check", "--root", ROOT)
        ninja = shutil.which("ninja") or str(
            Path(sys.executable).parent / ("ninja.exe" if sys.platform == "win32" else "ninja")
        )
        abi = f"cp{sys.version_info[0]}{sys.version_info[1]}"
        # The program is the same for each Python, so it is built and tried once.
        with_program = abi == manifest["FULL_SUITE_ABI"]
        run("cmake", "-S", ROOT, "-B", build, "-DBUILD_TESTING=ON", f"-DQUIXOTE_BUILD_COMMAND={'ON' if with_program else 'OFF'}",
            f"-DQUIXOTE_START_TOGETHER={'ON' if with_program and sys.platform == 'linux' else 'OFF'}",  # As for the library in the wheel.
            f"-DPython_EXECUTABLE={Path(sys.executable).as_posix()}",
            f"-DCMAKE_MAKE_PROGRAM={Path(ninja).as_posix()}")
        run("cmake", "--build", build, "--target", "_quixote_test", "sqltest", "adbc_dlopen_test", "-j4")
        if with_program:
            ending = ".exe" if sys.platform == "win32" else ""
            run("cmake", "--build", build, "--target", "quixote_command", "command_test", "-j4")
            for program in (build / f"quixote{ending}", command):
                run(build / f"command_test{ending}", program)
            if sys.platform == "linux":
                run(*python, ROOT / "tests/wheel/start_code.py", build / "quixote")
            if sys.platform in ("linux", "darwin"):
                verify_surface(build / "quixote")
            if args.artifacts:
                # Only a program that has passed gets out of here. command_archive.py packs it, as another user than that of a container.
                folder = args.artifacts / "command"
                folder.mkdir(exist_ok=True)
                folder.chmod(0o775)
                shutil.copy2(build / f"quixote{ending}", folder)
        import quixote.adbc
        run(build / ("adbc_dlopen_test.exe" if sys.platform == "win32" else "adbc_dlopen_test"), quixote.adbc.driver_path())  # Without Python.
        shutil.copytree(ROOT / "tests/python", "tests/python")
        shutil.copytree(ROOT / "tests/fixtures", "tests/fixtures")
        shutil.copytree(ROOT / "tests/sql_templates", "tests/sql_templates")  # Some tests run the queries of a template.
        shutil.copytree(ROOT / "examples/sancho", "examples/sancho")  # And one the programs of the guide.
        shutil.copytree(ROOT / "examples/front_page", "examples/front_page")
        shutil.copytree(ROOT / "examples/command", "examples/command")
        os.environ["QUIXOTE_TEST_EXTENSION_DIR"] = str(build)
        os.environ["QUIXOTE_TEST_PARQUET"] = "1"
        tests = (["tests/python"] if abi == manifest["FULL_SUITE_ABI"] else
                 [f"tests/python/{name}.py" for name in manifest["BINDING_TESTS"]])
        run(*python, "-m", "pytest", *tests, "-q", "--junitxml=checks.xml")
        for engine in ("quixote", "quixote-parquet"):
            run(*python, ROOT / "scripts/check_sql_tests.py", engine, build / ("sqltest.exe" if sys.platform == "win32" else "sqltest"), ROOT / "tests/sql")
        run(*python, ROOT / "examples/getting_started.py")
        run(*python, ROOT / "examples/parquet_roundtrip.py")
        run(*python, ROOT / "examples/sql.py")
        run(*python, ROOT / "examples/polars_sql.py")
        run(*python, ROOT / "examples/sql_parquet.py")
        run(*python, ROOT / "examples/sql_primary_key.py")
        run(*python, ROOT / "examples/sql_merge.py")
        run(*python, ROOT / "examples/sql_window_frames.py")
        run(*python, ROOT / "examples/asof_join.py")
        run(*python, ROOT / "examples/fill_gaps.py")
        run(*python, ROOT / "examples/window_join.py")
        run(*python, ROOT / "examples/valid_at_start.py")
        run(*python, ROOT / "examples/mean_over_time.py")
        run(*python, ROOT / "examples/trailing_price.py")
        run(*python, ROOT / "examples/named_calculation.py")
        run(*python, ROOT / "examples/sql_asof_join.py")
        run(*python, ROOT / "examples/sql_recursive.py")
        platform_name = {"linux": "linux", "darwin": "darwin", "win32": "windows"}[sys.platform]
        counts = manifest["validate_checks"]("checks.xml", platform=platform_name, abi=abi)
        import pyarrow
        import pyarrow.parquet
        if sys.platform == "win32":
            paths = {str(Path(path).resolve()) for path in loaded()
                     if Path(path).name.lower() in {"arrow.dll", "parquet.dll"}}
            expected = os.path.normcase(str(Path(pyarrow.__file__).resolve().parent))
            assert len(paths) == 2 and all(
                os.path.normcase(str(Path(path).parent)) == expected for path in paths
            ), paths
        else:
            paths = {str(Path(path).resolve()) for path in loaded()
                     if Path(path).name.startswith(("libarrow.", "libparquet."))}
            expected = Path(pyarrow.__file__).resolve().parent
            assert len(paths) == 2 and all(Path(path).parent == expected for path in paths), paths
        result = dict(python=sys.version, version=qe.__version__, origins=[str(p) for p in origins],
                      module_sha256=hashlib.sha256(origins[1].read_bytes()).hexdigest(),
                      checks=counts, arrow_libraries=sorted(paths),
                      baseline_libraries=sorted(baseline_libraries),
                      engine_libraries=sorted(dependencies))
        print("QUIXOTE_WHEEL_INTEROP_OK " + json.dumps(result), flush=True)
        passed = True
    finally:
        if args.artifacts:
            capture(args.artifacts, args.wheel, build,
                    outcome="passed" if passed else "failed",
                    module_path=Path(native.__file__) if native is not None else None,
                    error=repr(sys.exc_info()[1]) if not passed else None)


if __name__ == "__main__":
    main()

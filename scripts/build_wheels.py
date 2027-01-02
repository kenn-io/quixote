#!/usr/bin/env -S uv run --no-sync python
"""Build repaired wheel candidates from one sdist; never upload them."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
import tomllib

from command_archive import pack_command
from workspace import CCACHE_MAX_SIZE, DISPOSABLE_CI, check
from wheel_manifest import retire_images

ROOT = Path(__file__).resolve().parents[1]


def tool(name):
    found = shutil.which(name)
    if not found:
        raise SystemExit(f"missing {name}; see docs/development.md")
    return Path(found).resolve()


def finish(output):
    command = pack_command(output)
    print(f"QUIXOTE_COMMAND {command.name}" if command else "no program was built", flush=True)
    retire_images(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdist", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--only", help="One cibuildwheel identifier; omit for the host matrix")
    parser.add_argument("--python", type=Path, action="append", default=[],
                        help="Native macOS or Windows runtime interpreter; repeat for the full matrix")
    args = parser.parse_args()
    if not args.sdist.is_file():
        parser.error(f"source distribution does not exist: {args.sdist}")
    check(ROOT)
    print("QUIXOTE_WHEEL_SOURCE " + json.dumps({
        "name": args.sdist.name,
        "sha256": hashlib.sha256(args.sdist.read_bytes()).hexdigest(),
    }), flush=True)
    env = os.environ.copy()
    ccache = tool("ccache")
    if sys.platform == "linux":
        mold = tool("ld.mold")
        cache = Path(subprocess.check_output(
            [ccache, "--get-config", "cache_dir"], text=True).strip()).resolve()
        cache.mkdir(parents=True, exist_ok=True)
        artifacts = args.output_dir.resolve() / "evidence"
        artifacts.mkdir(parents=True, exist_ok=True)
        # Root is needed for cibuildwheel's container setup. Cache files remain
        # writable by the host's group, using the same bounded shared cache.
        create = ["--user", f"0:{os.getgid()}",
                  "--mount", f"type=bind,src={ccache.parent},dst=/quixote-tools/ccache,readonly",
                  "--mount", f"type=bind,src={mold.parent},dst=/quixote-tools/mold,readonly",
                  "--mount", f"type=bind,src={cache},dst=/ccache"]
        create += ["--mount", f"type=bind,src={artifacts},dst=/quixote-artifacts"]
        env["CIBW_CONTAINER_ENGINE"] = (
            "docker; disable_host_mount: true; create_args: " + shlex.join(create))
        configured = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["cibuildwheel"]["linux"]["repair-wheel-command"]
        repair = env.get("CIBW_REPAIR_WHEEL_COMMAND_LINUX", env.get("CIBW_REPAIR_WHEEL_COMMAND", configured))
        env["CIBW_REPAIR_WHEEL_COMMAND_LINUX"] = (
            "python -I {project}/scripts/wheel_manifest.py --capture-built {wheel} "
            "--artifacts /quixote-artifacts --build-dir {project}/build/wheel/portable && " + repair)
        # Every processor of the platform runs this. Kernels for newer ones are chosen when the program runs.
        baseline = "-march=" + {"x86_64": "x86-64", "aarch64": "armv8-a"}[platform.machine()]
        env["CIBW_ENVIRONMENT_LINUX"] = " ".join([
            'PATH="/quixote-tools/ccache:/quixote-tools/mold:$PATH"',
            "CMAKE_BUILD_PARALLEL_LEVEL=4", "CCACHE_DIR=/ccache",
            "QUIXOTE_WHEEL_ARTIFACT_DIR=/quixote-artifacts",
            f"CCACHE_MAXSIZE={CCACHE_MAX_SIZE}", "CCACHE_UMASK=002", "CCACHE_COMPILERCHECK=content",
            "CCACHE_BASEDIR=/project", "CMAKE_C_COMPILER_LAUNCHER=ccache",
            "CMAKE_CXX_COMPILER_LAUNCHER=ccache", f'CFLAGS="{baseline}"',
            f'CXXFLAGS="{baseline}"',
            'LDFLAGS="-B/quixote-tools/mold -fuse-ld=mold -Wl,--strip-debug"',
            'SKBUILD_CMAKE_DEFINE="QUIXOTE_START_TOGETHER=ON"',  # See scripts/link_start_first.py.
        ])
        if DISPOSABLE_CI:
            env["CIBW_ENVIRONMENT_LINUX"] += " GITHUB_ACTIONS=true"
    elif sys.platform == "darwin":
        from macos_wheels import build
        try:
            build(ROOT, args.sdist.resolve(), args.output_dir.absolute(),
                  args.python, args.only, ccache)
        except ValueError as error:
            parser.error(str(error))
        finish(args.output_dir.absolute())
        return
    elif sys.platform == "win32":
        from windows_wheels import build
        try:
            build(ROOT, args.sdist.resolve(), args.output_dir.absolute(),
                  args.python, args.only, ccache)
        except ValueError as error:
            parser.error(str(error))
        finish(args.output_dir.absolute())
        return
    else:
        parser.error(f"unsupported wheel build platform: {sys.platform}")
    command = [sys.executable, "-m", "cibuildwheel", str(args.sdist.resolve()),
               "--config-file", str(ROOT / "pyproject.toml"),
               "--output-dir", str(args.output_dir.absolute())]
    if args.only:
        command += ["--only", args.only]
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    finish(args.output_dir.absolute())


if __name__ == "__main__":
    main()

"""ADBC 1.1 driver for Quixote.

The driver is a shared library in this package, and links no Python, Arrow or
Parquet libraries. On Linux and macOS it is the package's Python module itself,
which a program without Python can load as well. Load it with any ADBC driver manager:

    import quixote.adbc
    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT 42 AS answer")
        print(cur.fetchall())

`connect()` needs the optional `adbc-driver-manager` package, and Arrow-returning
cursor methods such as `fetch_arrow_table()` also need PyArrow. Quixote runs in
autocommit mode only.

Other ADBC tools (for example databow) find drivers by name through a driver
manifest. `python -m quixote.adbc install` writes `quixote.toml` for this
installation, after which `--driver quixote` or a `quixote://` URI loads it.
"""
from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
import os
import pathlib
import sys

__all__ = ["driver_path", "connect", "manifest", "user_manifest_dir", "install_manifest"]


def driver_path() -> pathlib.Path:
    """Return the path of the Quixote ADBC driver library."""
    from . import _native

    path = pathlib.Path(_native.__file__)
    if sys.platform != "win32":
        return path
    # Windows cannot load that file without Python. The driver is beside it, also for editable installs.
    path = path.with_name("quixote_adbc.dll")
    if not path.is_file():
        raise FileNotFoundError(f"the Quixote ADBC driver is not installed: {path}")
    return path


def connect(*, db_kwargs: Mapping[str, str] | None = None, conn_kwargs: Mapping[str, str] | None = None):
    """Open a DB-API 2.0 connection to a new in-memory Quixote database.

    db_kwargs accepts quixote.cpu_threads, quixote.io_threads, quixote.memory_limit,
    quixote.query_memory_limit and quixote.kept_memory_limit (byte counts and thread
    counts as strings).
    """
    from adbc_driver_manager import dbapi

    return dbapi.connect(driver=str(driver_path()), entrypoint="AdbcDriverInit",
                         db_kwargs=dict(db_kwargs or {}), conn_kwargs=dict(conn_kwargs or {}), autocommit=True)


def manifest() -> str:
    """Return an ADBC driver manifest (TOML) for this installation's driver."""
    from . import __version__

    def text(value: str) -> str:
        # A JSON string is a TOML basic string, but JSON's surrogate-pair escapes for
        # characters outside the BMP are not valid TOML, so keep them literal.
        return json.dumps(value, ensure_ascii=False)

    return "\n".join([
        "manifest_version = 1",
        f"name = {text('Quixote')}",
        f"version = {text(__version__)}",
        f"license = {text('MIT')}",
        f"url = {text('https://quixote.sh')}",
        "",
        "[ADBC]",
        f"version = {text('1.1.0')}",
        "",
        "[Driver]",
        f"entrypoint = {text('AdbcDriverInit')}",
        f"shared = {text(str(driver_path()))}",
        "",
    ])


def user_manifest_dir() -> pathlib.Path:
    """Return the per-user directory that ADBC driver managers search for manifests."""
    if sys.platform == "darwin":
        return pathlib.Path.home() / "Library" / "Application Support" / "ADBC" / "Drivers"
    if sys.platform == "win32":
        return pathlib.Path(os.environ["LOCALAPPDATA"]) / "ADBC" / "Drivers"
    config = os.environ.get("XDG_CONFIG_HOME") or str(pathlib.Path.home() / ".config")
    return pathlib.Path(config) / "adbc" / "drivers"


def install_manifest(directory: str | os.PathLike[str] | None = None) -> pathlib.Path:
    """Write quixote.toml so ADBC tools can load this driver by the name quixote.

    The default directory is the user's ADBC driver directory. The manifest points
    at this installation, so reinstall it after moving or removing the environment.
    """
    target = pathlib.Path(directory) if directory is not None else user_manifest_dir()
    target.mkdir(parents=True, exist_ok=True)
    path = target / "quixote.toml"
    path.write_text(manifest(), encoding="utf-8")
    return path


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m quixote.adbc", description="Quixote ADBC driver tools")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("path", help="print the driver library path")
    commands.add_parser("manifest", help="print a driver manifest for this installation")
    install = commands.add_parser("install", help="write quixote.toml so ADBC tools find the driver by name")
    install.add_argument("--dir", help="manifest directory (default: the user's ADBC driver directory)")
    args = parser.parse_args(argv)
    if args.command == "path":
        print(driver_path())
    elif args.command == "manifest":
        print(manifest(), end="")
    else:
        print(install_manifest(args.dir))
    return 0


if __name__ == "__main__":
    sys.exit(_main())

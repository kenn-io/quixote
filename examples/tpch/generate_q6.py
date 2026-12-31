# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==2.0.1"]
# ///
"""Generate ordinary lineitem Parquet and an independent Q6 reference.

uv run --no-project examples/tpch/generate_q6.py data --scale 0.01
DuckDB is a data/reference tool, not a Quixote execution dependency.
"""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile

import duckdb


SQL = """SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"""


def generate(directory, scale):
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"lineitem-sf{scale}.parquet"
    manifest = directory / f"lineitem-sf{scale}.json"
    if path.exists() or manifest.exists():
        raise FileExistsError("reference output already exists")
    # Keep extension downloads out of the caller's DuckDB installation/state.
    with tempfile.TemporaryDirectory(prefix="q6-reference-", dir=directory) as extensions:
        with duckdb.connect(":memory:", config={"extension_directory": extensions,
                "autoload_known_extensions": "false", "autoinstall_known_extensions": "false"}) as db:
            db.install_extension("tpch")
            db.load_extension("tpch")
            db.execute("CALL dbgen(sf=?)", [float(scale)])
            reference = db.execute(SQL).fetchall()[0][0]
            schema = db.execute("DESCRIBE lineitem").fetchall()
            rows = db.execute("SELECT count(*) FROM lineitem").fetchall()[0][0]
            db.execute("COPY lineitem TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)", [str(path)])
            with path.open("rb") as data:
                digest = hashlib.file_digest(data, "sha256").hexdigest()
            report = dict(scale=str(scale), rows=rows, revenue=str(reference), query=SQL,
                schema=schema, file=path.name, sha256=digest, bytes=path.stat().st_size,
                duckdb_package=duckdb.__version__, engine=db.execute("SELECT * FROM pragma_version()").fetchall())
    manifest.write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory")
    parser.add_argument("--scale", type=Decimal, default=Decimal("0.01"))
    args = parser.parse_args()
    if not args.scale.is_finite() or args.scale <= 0:
        parser.error("scale must be positive and finite")
    print(json.dumps(generate(args.directory, args.scale), indent=2))

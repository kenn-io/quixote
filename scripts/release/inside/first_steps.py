"""What a user does first, with whatever is installed beside Quixote: one line for each step. A step that needs a library that is not there is left out."""
from __future__ import annotations

import importlib.util
from importlib import metadata
import os
import subprocess
import sys
import tempfile
import warnings

import quixote as qe

HAS = {name: importlib.util.find_spec(name) is not None for name in ("pyarrow", "pandas", "polars", "adbc_driver_manager", "duckdb", "numpy")}
failed: list[str] = []
warnings.simplefilter("error")
os.chdir(tempfile.mkdtemp())


def step(name: str, *needed: str):
    def run(function):
        if all(HAS[library] for library in needed):
            try:
                function()
                print("ok  ", name)
            except Exception as error:
                failed.append(name)
                print("FAIL", name, "-", type(error).__name__, str(error)[:300])
        return function

    return run


def python(*arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, *arguments], capture_output=True, text=True, check=True)


@step("version, metadata, license files, py.typed")
def _():
    package = metadata.metadata("quixote-engine")
    assert qe.__version__ == package["Version"], (qe.__version__, package["Version"])
    assert package["License-Expression"] == "MIT", package["License-Expression"]
    files = [str(file) for file in metadata.files("quixote-engine")]
    assert "quixote/py.typed" in files
    assert all(any(name in file for file in files) for name in ("LICENSE", "NOTICE")), files


@step("importing Quixote imports no other library")
def _():
    loaded = set(python("-W", "error", "-c", "import sys, quixote; print(*{name.partition('.')[0] for name in sys.modules})").stdout.split())
    assert not loaded & set(HAS), loaded & set(HAS)


@step("SQL without any library")
def _():
    rows = qe.sql("SELECT x % 3 AS k, sum(x) AS s, 'a' || max(x) AS t FROM range(10) AS r(x) GROUP BY k ORDER BY k").collect()
    assert rows.num_rows == 3, rows.num_rows


@step("a Parquet file written and read without any library")
def _():
    qe.execute("COPY (SELECT range AS x, 'text ' || range AS s, DATE '2026-01-01' AS d FROM range(1000)) TO 'a.parquet' (FORMAT PARQUET)")
    assert qe.sql("SELECT x FROM 'a.parquet' WHERE x > 900").collect().num_rows == 99


@step("the default runtime")
def _():
    runtime = qe.default_runtime()
    print(f"       {runtime.cpu_threads} threads and {runtime.memory_limit >> 20} MiB, on a machine with {os.cpu_count()} processors")


@step("PyArrow in and out", "pyarrow")
def _():
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table({"x": [1, 2, None], "s": ["a", None, "ü"], "l": [[1], [], None], "d": pa.array([1, 2, 3], pa.decimal128(9, 2))})
    assert qe.from_arrow(table).filter(qe.col("x") > 1).to_arrow().num_rows == 1
    assert pa.table(qe.from_arrow(table).collect()).equals(table)
    assert pq.read_table("a.parquet").num_rows == 1000
    pq.write_table(table, "b.parquet")
    assert qe.scan_parquet("b.parquet").to_arrow().to_pylist() == table.to_pylist()


@step("Polars in and out", "polars")
def _():
    import polars as pl

    frame = pl.DataFrame({"x": [1, 2, None], "s": ["a", None, "ü"], "l": [[1], [], None]})
    session = qe.Session()
    session.register("a", frame)
    rows = session.sql("SELECT s, x FROM a WHERE x IS NULL").to_polars().rows()
    assert rows == [("ü", None)], rows
    assert qe.from_arrow(frame).to_polars().equals(frame)
    assert pl.DataFrame(qe.sql("SELECT 1 AS x").collect()).rows() == [(1,)]
    assert pl.read_parquet("a.parquet").height == 1000


@step("pandas in and out", "pandas", "pyarrow")  # pandas itself needs PyArrow to give or take Arrow data.
def _():
    import pandas as pd

    session = qe.Session()
    session.register("a", pd.DataFrame({"x": [1, 2, 3], "s": ["a", None, "ü"]}))
    frame = pd.DataFrame.from_arrow(session.sql("SELECT s, x FROM a WHERE x >= 2 ORDER BY x").collect())
    assert list(frame["x"]) == [2, 3], frame


@step("ADBC through the driver manager", "adbc_driver_manager", "pyarrow")
def _():
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT ? + 1 AS x", (41,))
        assert cursor.fetchone() == (42,)
        cursor.execute("SELECT count(*) AS n FROM 'a.parquet'")
        assert cursor.fetch_arrow_table().to_pylist() == [{"n": 1000}]


@step("the ADBC driver by its path, without the Python package", "adbc_driver_manager", "pyarrow")
def _():
    import quixote.adbc

    subprocess.run([sys.executable, "-c", """
import sys
from adbc_driver_manager import dbapi
with dbapi.connect(driver=sys.argv[1], autocommit=True) as connection, connection.cursor() as cursor:
    cursor.execute("SELECT 1 AS x")
    assert cursor.fetchall() == [(1,)] and "quixote" not in sys.modules
""", str(quixote.adbc.driver_path())], check=True)


@step("a missing library is named")
def _():
    for library, method in (("pyarrow", "to_arrow"), ("polars", "to_polars")):
        if HAS[library]:
            continue
        try:
            getattr(qe.sql("SELECT 1 AS x"), method)()
        except ImportError as error:
            assert library in str(error), error
        else:
            raise AssertionError(f"{method}() works without {library}")


print(len(failed), "steps failed, Python", sys.version.split()[0], "beside", [name for name, there in HAS.items() if there] or "nothing")
sys.exit(bool(failed))

# SPDX-License-Identifier: MIT
"""The options of COPY ... TO: what counts as one, and that a wrong one leaves the file alone."""

import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
OLD = b"what was there before"


@pytest.fixture
def session():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        yield session


@pytest.fixture
def target(tmp_path):
    path = tmp_path / "out.parquet"
    path.write_bytes(OLD)
    return path


@pytest.mark.parametrize("options", [
    "", "()", "(FORMAT PARQUET)", "(OVERWRITE)", "(OVERWRITE, FORMAT PARQUET)", "(OVERWRITE true)", "(overwrite TRUE)", "(OVERWRITE 'yes')", "(OVERWRITE 't')",
    "(OVERWRITE 1)", "(OVERWRITE '1')", "(FORMAT 'parquet', COMPRESSION 'snappy', OVERWRITE \"true\")", "(COMPRESSION zstd, COMPRESSION_LEVEL 3)",
])
def test_replaces_the_file(session, target, options):
    assert session.execute(f"COPY (SELECT 1 AS a) TO '{target}' {options}").table is None
    assert pq.read_table(target).to_pylist() == [{"a": 1}]


@pytest.mark.parametrize("value", ["false", "FALSE", "'no'", "'f'", "0", "'0'"])
def test_keeps_the_file(session, target, value):
    with pytest.raises(OSError):  # Each system has its own words for a file that exists.
        session.execute(f"COPY (SELECT 1 AS a) TO '{target}' (OVERWRITE {value})")
    assert target.read_bytes() == OLD
    session.execute(f"COPY (SELECT 1 AS a) TO '{target.with_name('new.parquet')}' (OVERWRITE {value})")
    assert pq.read_table(target.with_name("new.parquet")).to_pylist() == [{"a": 1}]


WRONG = [
    ("OVERWRITE maybe", ValueError, "OVERWRITE is true or false, not 'maybe'"), ("OVERWRITE off", ValueError, "true or false, not 'off'"),
    ("OVERWRITE ''", ValueError, "true or false"), ("OVERWRITE NULL", ValueError, "true or false, not 'NULL'"),
    ("OVERWRITE false, OVERWRITE true", ValueError, "COPY has the option overwrite twice"), ("OVERWRITE true, Overwrite true", ValueError, "overwrite twice"),
    ("OVERWRITE, OVERWRITE", ValueError, "overwrite twice"), ("FORMAT parquet, FORMAT parquet", ValueError, "format twice"),
    ("COMPRESSION zstd, COMPRESSION snappy", ValueError, "compression twice"), ("COMPRESSION_LEVEL 3, COMPRESSION_LEVEL 4", ValueError, "compression_level twice"),
    ("COMPRESSION ''", ValueError, "expected a name for COMPRESSION"), ("COMPRESSION", ValueError, "expected a name for COMPRESSION, got '\\)'"),
    ("COMPRESSION strong", ValueError, "unknown Parquet compression: strong"), ("COMPRESSION_LEVEL high", ValueError, "expected an integer"),
    ("FORMAT csv", NotImplementedError, "FORMAT PARQUET or FORMAT VORTEX"), ("FORMAT ''", ValueError, "expected a name for FORMAT"),
    ("COMPRESSION_LEVEL 23", ValueError, "from 1 to 22"), ("COMPRESSION_LEVEL 0, COMPRESSION zstd", ValueError, "from 1 to 22"),
    ("COMPRESSION_LEVEL 3, COMPRESSION snappy", ValueError, "only zstd has a compression level"), ("COMPRESSION none, COMPRESSION_LEVEL 3", ValueError, "only zstd"),
    ("COMPRESSION zstd, FORMAT vortex", ValueError, "Vortex files do not take"), ("FORMAT vortex, COMPRESSION_LEVEL 3", ValueError, "Vortex files do not take"),
    ("OVERWRITTEN true", NotImplementedError, "unsupported COPY option: overwritten"), ("FILENAME 5", NotImplementedError, "unsupported COPY option: filename"),
]


@pytest.mark.parametrize(("options", "error", "message"), WRONG)
def test_a_wrong_option_leaves_the_file_alone(session, target, monkeypatch, options, error, message):
    monkeypatch.chdir(target.parent)
    # The first query would fail as well, but nobody computes it.
    for query in ("SELECT 1 % 0 AS a", "SELECT 1 AS a"):
        with pytest.raises(error, match=message):
            session.execute(f"COPY ({query}) TO 'out.parquet' ({options})")
    assert os.listdir(target.parent) == ["out.parquet"] and target.read_bytes() == OLD


@pytest.mark.parametrize(("options", "error", "message"), WRONG)
def test_a_script_with_a_wrong_option_runs_nothing(session, target, options, error, message):
    session.execute("CREATE TABLE t AS SELECT 7 AS a")
    copy = f"COPY t TO '{target}' ({options})"
    for script in (f"DROP TABLE t; {copy}", f"CREATE OR REPLACE TABLE t AS SELECT 8 AS a; {copy}", f"CREATE TABLE u AS FROM t; {copy}; DROP TABLE t"):
        with pytest.raises(error, match=message):
            session.execute(script)
    assert session.tables() == ["t"] and pa.table(session.sql("FROM t").collect()).to_pylist() == [{"a": 7}]
    assert target.read_bytes() == OLD


def test_errors_say_where(session, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    statement = "COPY (SELECT 1 AS a) TO 'x.parquet' (OVERWRITE false, OVERWRITE maybe)"
    with pytest.raises(ValueError, match=f"line 1, column {statement.rindex('OVERWRITE') + 1}: COPY has the option overwrite twice"):
        session.execute(statement)
    with pytest.raises(ValueError, match=f"line 1, column {statement.index('maybe') + 1 - 17}: OVERWRITE is true or false"):
        session.execute(statement.replace("OVERWRITE false, ", ""))


@pytest.mark.parametrize("options", [options for options, _, _ in WRONG if not options.startswith(("COMPRESSION strong", "FORMAT csv", "COMPRESSION_LEVEL high", "COMPRESSION_LEVEL 23", "COMPRESSION_LEVEL 0,"))])
def test_duckdb_refuses_the_same(target, options):
    with duckdb.connect() as db, pytest.raises(duckdb.Error):
        db.execute(f"COPY (SELECT 1 AS a) TO '{target}' ({options})")

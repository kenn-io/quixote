"""A query must not combine the footer it was planned with and a file that has changed since."""
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS = 4000
CHANGED = "Parquet file changed since planning"


def write(path, start, rows=ROWS):
    # Plain, uncompressed integers: files with other values have the same size and layout.
    table = pa.table({"a": pa.array(range(start, start + rows), pa.int64())})
    pq.write_table(table, path, row_group_size=500, compression="none", use_dictionary=False)


def rewrite(path, rows=ROWS):
    before = path.stat()
    write(path, 1_000_000, rows)
    # Some kernels count file times in steps of milliseconds. Go past the last one.
    while path.stat().st_ctime_ns == before.st_ctime_ns:
        os.utime(path)
    return path.stat().st_size - before.st_size


def rewrite_in_place(path):
    assert rewrite(path) == 0


def shorten(path):
    assert rewrite(path, rows=600) < 0


def replace(path):
    other = path.with_name("other")
    write(other, 1_000_000)
    other.replace(path)


CHANGES = {
    "in_place": (rewrite_in_place, CHANGED),
    "renamed_over": (replace, CHANGED),
    "shorter": (shorten, CHANGED),
    "deleted": (os.unlink, "No such file|cannot find"),
}

# Windows does not replace or delete a file that is open. Only a scan of one file keeps it open.
CASES = [(count, change) for count in (1, 3) for change in CHANGES
         if not (sys.platform == "win32" and count == 1 and change in ("renamed_over", "deleted"))]

# What a query needs of the file: its values, only the statistics, or only the number of rows.
STATEMENTS = {
    "values": "SELECT max(a) AS x FROM t",
    "statistics": "SELECT count(a) AS x FROM t WHERE a >= 1000000",
    "row_count": "SELECT count(*) AS x FROM t",
}


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session
        assert runtime.stats()["working_live_bytes"] == 0


def make_files(tmp_path, count):
    paths = [tmp_path / f"{i}.parquet" for i in range(count)]
    for i, path in enumerate(paths):
        write(path, i * ROWS)
    return paths


@pytest.mark.parametrize("statement", STATEMENTS)
@pytest.mark.parametrize("count, change", CASES)
def test_a_file_that_changed_after_planning_fails_the_query(tmp_path, session, count, change, statement):
    paths = make_files(tmp_path, count)
    apply, message = CHANGES[change]
    session.register("t", session.scan_parquet(paths))
    planned = session.sql(STATEMENTS[statement])
    before = planned.to_arrow().to_pydict()["x"]
    assert before == [{"values": count * ROWS - 1, "statistics": 0, "row_count": count * ROWS}[statement]]
    apply(paths[-1])
    # The query planned before the change, and one planned later over the scan that is still open.
    for query in (planned, session.sql(STATEMENTS[statement])):
        with pytest.raises(OSError, match=message):
            query.collect()


@pytest.mark.parametrize("count", [1, 3])
def test_a_registered_path_reads_the_file_that_is_there(tmp_path, session, count):
    paths = make_files(tmp_path, count)
    session.register("t", paths)
    assert session.sql(STATEMENTS["statistics"]).to_arrow().to_pydict() == {"x": [0]}
    rewrite_in_place(paths[-1])
    assert session.sql(STATEMENTS["statistics"]).to_arrow().to_pydict() == {"x": [ROWS]}
    replace(paths[-1])
    assert session.sql(STATEMENTS["values"]).to_arrow().to_pydict() == {"x": [1_000_000 + ROWS - 1]}


def test_an_empty_file_that_got_rows_fails_the_query(tmp_path, session):
    paths = make_files(tmp_path, 2)
    with pq.ParquetWriter(paths[-1], pa.schema([("a", pa.int64())])):
        pass
    session.register("t", session.scan_parquet(paths))
    assert session.sql(STATEMENTS["row_count"]).to_arrow().to_pydict() == {"x": [ROWS]}
    write(paths[-1], 0)
    with pytest.raises(OSError, match=CHANGED):
        session.sql(STATEMENTS["row_count"]).collect()


def big_file(path, value):
    # More than a stream reads ahead with one context.
    table = pa.table({"a": pa.array([value] * 2_000_000, pa.int64())})
    pq.write_table(table, path, row_group_size=50_000, compression="none", use_dictionary=False, write_statistics=False)


@pytest.mark.parametrize("where", ["", " WHERE a = 1"])
def test_a_file_rewritten_while_it_is_read_fails_the_query(tmp_path, session, where):
    path, other = tmp_path / "a", tmp_path / "b"
    big_file(path, 1)
    big_file(other, 2)
    with session.sql(f"SELECT a FROM '{path}'{where}").stream(max_contexts=1) as stream:
        seen = set(pa.record_batch(next(stream)).to_pydict()["a"])
        # The same size and layout, and never shorter in between.
        with open(path, "r+b") as file:
            file.write(other.read_bytes())
        with pytest.raises(OSError, match=CHANGED):
            for batch in stream:
                seen.update(pa.record_batch(batch).to_pydict()["a"])
    assert seen == {1}


if sys.platform != "win32":
    def test_a_file_replaced_while_it_is_read_keeps_its_old_rows(tmp_path, session):
        path, other = tmp_path / "a", tmp_path / "b"
        big_file(path, 1)
        big_file(other, 2)
        rows = 0
        with session.sql(f"SELECT a FROM '{path}'").stream(max_contexts=1) as stream:
            rows += pa.record_batch(next(stream)).num_rows
            other.replace(path)
            for batch in stream:
                batch = pa.record_batch(batch)
                rows += batch.num_rows
                assert batch["a"].unique().to_pylist() == [1]
        assert rows == 2_000_000


def test_a_relative_path_survives_a_change_of_folder(tmp_path, session, monkeypatch):
    make_files(tmp_path, 1)
    monkeypatch.chdir(tmp_path)
    scan = session.scan_parquet("0.parquet")
    monkeypatch.chdir(tmp_path.parent)
    assert scan.collect().num_rows == ROWS

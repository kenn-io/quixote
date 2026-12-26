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


def let_time_pass(path):
    # Some systems count file times in steps of milliseconds. Go on until a file written now
    # gets a later time than this one.
    probe = path.with_name("probe")
    probe.touch()
    while probe.stat().st_mtime_ns <= path.stat().st_mtime_ns:
        os.utime(probe)


def rewrite_in_place(path):
    let_time_pass(path)
    size = path.stat().st_size
    write(path, 1_000_000)
    assert path.stat().st_size == size


def shorten(path):
    # The size alone tells, whatever the time.
    write(path, 1_000_000, rows=600)


def replace(path):
    other = path.with_name("other")
    write(other, 1_000_000)
    other.replace(path)


def rewrite_and_reset_the_time(path):
    # Only the time of change and the footer still tell.
    before = path.stat()
    rewrite_in_place(path)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert path.stat().st_mtime_ns == before.st_mtime_ns


def damage_the_end(path):
    before = path.stat()
    let_time_pass(path)
    with open(path, "r+b") as file:
        file.seek(-4, os.SEEK_END)
        file.write(b"none")
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))


CHANGES = {
    "in_place": (rewrite_in_place, CHANGED),
    "in_place_with_its_old_time": (rewrite_and_reset_the_time, CHANGED),
    "damaged_end": (damage_the_end, CHANGED),
    "renamed_over": (replace, CHANGED),
    "shorter": (shorten, CHANGED),
    "deleted": (os.unlink, "No such file|cannot find"),
}

# On Windows an open file cannot be replaced, and a deleted one stays until it is closed.
# Only a scan of one file keeps it open between planning and running.
CASES = [(count, change) for count in (1, 3) for change in CHANGES
         if not (sys.platform == "win32" and count == 1 and change in ("renamed_over", "deleted"))]

# What a query needs of the file: its values, only the statistics, or only the number of rows.
STATEMENTS = {
    "values": "SELECT max(a + 0) AS x FROM t",
    "extremes": "SELECT max(a) AS x FROM t",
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
    assert before == [{"values": count * ROWS - 1, "extremes": count * ROWS - 1, "statistics": 0, "row_count": count * ROWS}[statement]]
    apply(paths[-1])
    # The query planned before the change, and one planned later over the scan that is still open.
    for query in (planned, session.sql(STATEMENTS[statement])):
        with pytest.raises(OSError, match=message):
            query.collect()


def add_link(path):
    let_time_pass(path)
    os.link(path, path.with_name(f"{path.name}.link"))


def change_mode(path):
    let_time_pass(path)
    path.chmod(0o600)


# These move the time of change, but the file is the same.
HARMLESS = {"link": add_link, "mode": change_mode}


@pytest.mark.parametrize("statement", STATEMENTS)
@pytest.mark.parametrize("change", HARMLESS)
@pytest.mark.parametrize("count", [1, 3])
def test_another_name_or_mode_does_not_fail_the_query(tmp_path, session, count, change, statement):
    paths = make_files(tmp_path, count)
    with pq.ParquetWriter(tmp_path / "empty", pa.schema([("a", pa.int64())])):
        pass
    if count > 1:
        paths.append(tmp_path / "empty")
    session.register("t", session.scan_parquet(paths))
    planned = session.sql(STATEMENTS[statement])
    before = planned.to_arrow().to_pydict()
    for path in paths:
        HARMLESS[change](path)
    assert planned.to_arrow().to_pydict() == before
    # The new time of change does not hide what happens later.
    rewrite_in_place(paths[0])
    with pytest.raises(OSError, match=CHANGED):
        planned.collect()


@pytest.mark.parametrize("statement", STATEMENTS)
def test_a_scan_of_one_file_keeps_it_open(tmp_path, session, statement):
    """So it goes on when nobody may open the file any more, but still sees that there are other data in it."""
    path, = make_files(tmp_path, 1)
    session.register("t", session.scan_parquet(path))
    planned = session.sql(STATEMENTS[statement])
    before = planned.to_arrow().to_pydict()
    let_time_pass(path)
    path.chmod(0)
    assert planned.to_arrow().to_pydict() == before
    path.chmod(0o600)
    rewrite_and_reset_the_time(path)
    path.chmod(0)
    with pytest.raises(OSError, match=CHANGED):
        planned.collect()
    path.chmod(0o600)


def test_the_whole_of_a_large_footer_counts(tmp_path, session):
    """It is compared in pieces. Only a byte far from its ends differs in the second file."""
    paths = [tmp_path / name for name in ("a", "b")]
    for path, note in zip(paths, ("x", "y")):
        schema = pa.schema([("a", pa.int64())], metadata={"note": "-" * 40_000 + note + "-" * 40_000})
        pq.write_table(pa.table({"a": range(10)}, schema=schema), path)
    path, other = paths
    query = session.scan_parquet(path)
    add_link(path)
    assert query.collect().num_rows == 10
    before = path.stat()
    with open(path, "r+b") as file:
        file.write(other.read_bytes())
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert path.stat().st_size == before.st_size
    with pytest.raises(OSError, match=CHANGED):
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


@pytest.mark.parametrize("empty", [False, True])
def test_a_limit_does_not_need_the_files_behind_it(tmp_path, session, empty):
    paths = make_files(tmp_path, 2)
    if empty:
        with pq.ParquetWriter(paths[-1], pa.schema([("a", pa.int64())])):
            pass
    scan = session.scan_parquet(paths)
    let_time_pass(paths[-1])
    write(paths[-1], 1_000_000)
    assert pa.table(scan.limit(1).collect(max_contexts=1)).to_pydict() == {"a": [0]}
    with pytest.raises(OSError, match=CHANGED):
        scan.collect(max_contexts=1)


# One reader, four that do not read ahead because they have too little memory for it, and four that do.
READERS = [{"max_contexts": 1}, {"max_contexts": 4, "memory_limit": "64 MiB"}, {"max_contexts": 4, "memory_limit": "512 MiB"}]


@pytest.mark.parametrize("readers", READERS)
@pytest.mark.parametrize("group_rows", [500, ROWS])
def test_a_limit_needs_the_files_before_its_last_row(tmp_path, readers, group_rows):
    # The second and the last file were empty and have got rows since.
    paths = [tmp_path / f"{i}.parquet" for i in range(4)]
    for path, rows in zip(paths, (ROWS, 0, ROWS, 0)):
        pq.write_table(pa.table({"a": pa.array(range(rows), pa.int64())}), path, row_group_size=group_rows)
    with make_runtime(cpu_threads=2, memory_limit="1 GiB") as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as session:
        first, all_files = session.scan_parquet(paths[:2]), session.scan_parquet(paths)
        for path in (paths[1], paths[3]):
            write(path, 0)
        for scan in (first, all_files):
            for limit in (1, ROWS):
                assert scan.limit(limit).collect(**readers).num_rows == limit
            with pytest.raises(OSError, match=CHANGED):
                scan.limit(ROWS + 1).collect(**readers)


@pytest.mark.parametrize("count", [1, 2])
def test_a_condition_that_nothing_meets_needs_no_file(tmp_path, session, count):
    paths = make_files(tmp_path, count)
    if count > 1:
        with pq.ParquetWriter(paths[0], pa.schema([("a", pa.int64())])):
            pass
    session.register("t", session.scan_parquet(paths))
    query = session.sql("SELECT a FROM t WHERE a > 10 AND a < 5")
    for path in paths:
        write(path, 1_000_000)
    assert query.collect().num_rows == 0


GROUPS = 200


def many_groups(path, value):
    # A context holds a few batches ahead of the stream, and each row group is a batch of its
    # own. After the first one nearly all of these small groups are still to be read.
    table = pa.table({"a": pa.array([value] * GROUPS, pa.int64())})
    pq.write_table(table, path, row_group_size=1, compression="none", use_dictionary=False, write_statistics=False)


# Without a filter the stream delivers the new rows. With one it drops them, and with two files
# the scan goes on to the next file afterwards.
@pytest.mark.parametrize("count, where", [(1, ""), (1, " WHERE a = 1"), (2, " WHERE a = 1")])
def test_a_file_rewritten_while_it_is_read_fails_the_query(tmp_path, session, count, where):
    paths, other = [tmp_path / name for name in "ab"[:count]], tmp_path / "other"
    for path in paths:
        many_groups(path, 1)
    many_groups(other, 2)
    session.register("t", paths)
    with session.sql(f"SELECT a FROM t{where}").stream(max_contexts=1) as stream:
        seen = set(pa.record_batch(next(stream)).to_pydict()["a"])
        let_time_pass(paths[0])
        # The same size and layout, and never shorter in between.
        with open(paths[0], "r+b") as file:
            file.write(other.read_bytes())
        with pytest.raises(OSError, match=CHANGED):
            for batch in stream:
                seen.update(pa.record_batch(batch).to_pydict()["a"])
    # Windows may set the time of a write only when the writer closes the file.
    assert seen == {1} or sys.platform == "win32"


@pytest.mark.parametrize("change", HARMLESS)
def test_files_that_get_another_name_or_mode_while_a_query_reads_them(tmp_path, session, change):
    paths = [tmp_path / name for name in "abc"]
    for path in paths:
        many_groups(path, 1)
    session.register("t", paths)
    with session.sql("SELECT a FROM t").stream(max_contexts=1) as stream:
        rows = pa.record_batch(next(stream)).num_rows
        assert rows < GROUPS  # So the other two are still to be opened.
        for path in paths:
            HARMLESS[change](path)
        for batch in stream:
            rows += batch.num_rows
    assert rows == 3 * GROUPS


if sys.platform != "win32":
    def test_a_named_pipe_in_place_of_the_file_is_not_opened(tmp_path, session):
        """Opening it would wait for somebody who writes to it."""
        (path,) = make_files(tmp_path, 1)
        scan = session.scan_parquet(path)
        path.unlink()
        os.mkfifo(path)
        with pytest.raises(OSError, match=CHANGED):
            scan.collect()

    def test_a_file_replaced_while_it_is_read_keeps_its_old_rows(tmp_path, session):
        path, other = tmp_path / "a", tmp_path / "b"
        many_groups(path, 1)
        many_groups(other, 2)
        rows = 0
        with session.sql(f"SELECT a FROM '{path}'").stream(max_contexts=1) as stream:
            rows += pa.record_batch(next(stream)).num_rows
            assert rows < GROUPS // 2
            let_time_pass(path)
            other.replace(path)
            for batch in stream:
                batch = pa.record_batch(batch)
                rows += batch.num_rows
                assert batch["a"].unique().to_pylist() == [1]
        assert rows == GROUPS


def test_a_relative_path_survives_a_change_of_folder(tmp_path, session, monkeypatch):
    make_files(tmp_path, 1)
    monkeypatch.chdir(tmp_path)
    scan = session.scan_parquet("0.parquet")
    monkeypatch.chdir(tmp_path.parent)
    assert scan.collect().num_rows == ROWS

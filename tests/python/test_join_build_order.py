"""A join's build side that is a join itself keeps the order of its rows only where that is worth something."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet component not selected")

GROUPS, ROWS = 150, 10


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    """`facts` keeps two rows of each row group. `id` is sorted, `other` holds the same numbers scattered."""
    path = tmp_path_factory.mktemp("build")
    n = GROUPS * ROWS
    ids = range(n)
    facts = pa.table({"id": ids, "other": [i * 7 % n for i in ids], "kept": [i % ROWS < 2 for i in ids],
                      "part": [i % 50 for i in ids]})
    pq.write_table(facts, path / "facts.parquet", row_group_size=ROWS)
    pq.write_table(pa.table({"p": range(50), "size": [i % 4 for i in range(50)]}), path / "parts.parquet")
    # Every number twice, so that a probe row can meet several build rows and the other way round.
    pq.write_table(pa.table({"key": [i % n for i in range(2 * n)], "u": range(2 * n)}), path / "probe.parquet",
                   row_group_size=400)
    return path


def query(session, files, key):
    """Join `probe` to the kept facts and their parts, which is a build side with a join in it."""
    facts = session.scan_parquet(files / "facts.parquet").filter(qe.col("kept"))
    build = facts.join(session.scan_parquet(files / "parts.parquet"), left_on="part", right_on="p")
    return session.scan_parquet(files / "probe.parquet").join(build, left_on="key", right_on=key)


def matches(key):
    """(u, id, size) for each probe row and its build row, in the order of the probe rows."""
    n = GROUPS * ROWS
    build = {(i if key == "id" else i * 7 % n): (i, i % 50 % 4) for i in range(n) if i % ROWS < 2}
    return [(u, *build[u % n]) for u in range(2 * n) if u % n in build]


@pytest.mark.parametrize("workers", [1, 4, 8])
@pytest.mark.parametrize("key", ["id", "other"])
def test_visible_order_does_not_depend_on_the_workers(files, workers, key):
    expected = matches(key)
    with qe.Runtime(cpu_threads=workers, io_threads=2) as runtime, qe.Session(runtime) as s:
        rows = query(s, files, key).select("u", "id", "size")
        for q, want in ((rows, expected), (rows.limit(70), expected[:70]),
                        (rows.sort("size"), sorted(expected, key=lambda row: row[2]))):
            assert [tuple(row.values()) for row in pa.table(q.collect()).to_pylist()] == want


@pytest.mark.parametrize(("key", "gathers"), [("other", True), ("id", False)])
def test_only_a_sorted_key_keeps_the_small_batches_in_order(files, key, gathers):
    expected = matches(key)
    with qe.Runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as s:
        result = query(s, files, key).select(
            qe.count_rows().alias("n"), qe.col("u").sum().alias("u"), qe.col("size").sum().alias("size")).collect(profile=True)
    assert pa.table(result).to_pylist() == [
        {"n": len(expected), "u": sum(r[0] for r in expected), "size": sum(r[2] for r in expected)}]
    # The scan of the facts hands on 300 rows from 150 row groups.
    scan = next(op for op in result.profile.operators if op["name"] == "Project" and op["rows_out"] == 300)
    assert (scan["batches_out"] < GROUPS / 2) == gathers

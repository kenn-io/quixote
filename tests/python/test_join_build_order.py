"""A join's build side that is a join itself keeps the order of its rows only where that is worth something."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet component not selected")

GROUPS, ROWS = 150, 10
N = GROUPS * ROWS


def key_of(name, row):
    """Every number twice: `id` is sorted, and `other` has the second one 75 row groups after the first."""
    return row // 2 if name == "id" else row * 7 % (N // 2)


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    """`facts` keeps two rows of each row group."""
    path = tmp_path_factory.mktemp("build")
    rows = range(N)
    facts = pa.table({"row": rows, "id": [key_of("id", i) for i in rows], "other": [key_of("other", i) for i in rows],
                      "zero": [0] * N, "text": ["x"] * N, "kept": [i % ROWS < 2 for i in rows], "part": [i % 50 for i in rows]})
    pq.write_table(facts, path / "facts.parquet", row_group_size=ROWS)
    pq.write_table(pa.table({"p": range(50), "size": [i % 4 for i in range(50)]}), path / "parts.parquet")
    # The last 150 numbers of the facts have no probe row.
    pq.write_table(pa.table({"u": rows, "key": [i % 600 for i in rows], "none": [0] * N, "same": ["x"] * N}),
                   path / "probe.parquet", row_group_size=100)
    return path


def query(session, files, how, left_on, right_on, nested="inner"):
    """Join `probe` to the kept facts and their parts, which is a build side with a join in it."""
    parts = session.scan_parquet(files / "parts.parquet")
    facts = session.scan_parquet(files / "facts.parquet").filter(qe.col("kept"))
    build = facts.join(parts, left_on="part", right_on="p")
    if nested == "right_semi":
        build = parts.select("p").join(build, left_on="p", right_on="part", how="right_semi")
    return session.scan_parquet(files / "probe.parquet").join(build, left_on=left_on, right_on=right_on, how=how)


def joined(how, key):
    """(u, row, size) in the order that a join promises: probe rows first, then build rows without a match."""
    build = [i for i in range(N) if i % ROWS < 2]
    found = {}
    for i in build:
        found.setdefault(key_of(key, i), []).append(i)
    if how in ("right_semi", "right_anti"):
        return [(i, i % 50 % 4) for i in build if (key_of(key, i) < 600) == (how == "right_semi")]
    rows = []
    for u in range(N):
        matches = found.get(u % 600, [])
        rows += [(u, i, i % 50 % 4) for i in matches]
        if not matches and how == "full":
            rows.append((u, None, None))
    if how == "full":
        rows += [(None, i, i % 50 % 4) for i in build if key_of(key, i) >= 600]
    return rows


@pytest.mark.parametrize("workers", [1, 4, 8])
@pytest.mark.parametrize("key", ["id", "other"])
@pytest.mark.parametrize("how", ["inner", "full", "right_semi", "right_anti"])
def test_visible_order_does_not_depend_on_the_workers(files, workers, key, how):
    expected = joined(how, key)
    columns = ("row", "size") if how.startswith("right") else ("u", "row", "size")
    with qe.Runtime(cpu_threads=workers, io_threads=2) as runtime, qe.Session(runtime) as s:
        rows = query(s, files, how, "key", key).select(*columns)
        for q, want in ((rows, expected), (rows.limit(70), expected[:70]),
                        (rows.sort("size"), sorted(expected, key=lambda row: (row[-1] is None, row[-1])))):
            assert [tuple(row.values()) for row in pa.table(q.collect()).to_pylist()] == want


@pytest.mark.parametrize("nested", ["inner", "right_semi"])
@pytest.mark.parametrize(("left_on", "right_on", "gathers"), [
    ("key", "other", True), ("key", "id", False),
    (["key", "none"], ["other", "zero"], True), (["key", "none"], ["id", "zero"], False),
    (["key", "same"], ["id", "text"], True)])
def test_only_a_sorted_key_keeps_the_small_batches_in_order(files, left_on, right_on, gathers, nested):
    expected = joined("inner", right_on if isinstance(right_on, str) else right_on[0])
    with qe.Runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as s:
        result = query(s, files, "inner", left_on, right_on, nested).select(
            qe.count_rows().alias("n"), qe.col("u").sum().alias("u"), qe.col("row").sum().alias("row")).collect(profile=True)
    assert pa.table(result).to_pylist() == [
        {"n": len(expected), "u": sum(r[0] for r in expected), "row": sum(r[1] for r in expected)}]
    # Only the facts have a filter. The step above it hands on 300 rows from 150 row groups.
    operators = {op["id"]: op for op in result.profile.operators}
    kept = next(op for op in operators.values() if op["name"] == "Filter")
    scan = operators[kept["parent_id"]]
    assert scan["rows_out"] == 300 and (scan["batches_out"] < GROUPS / 2) == gathers

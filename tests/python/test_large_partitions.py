"""Windows whose functions need a few rows at most, over a partition that is larger than the memory of the query."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 20_000


@pytest.mark.parametrize("threads", [1, 2])
@pytest.mark.parametrize("query", [
    "SELECT DISTINCT ON (k) k, s, i FROM (SELECT t.* FROM t JOIN few ON t.v % 5 = few.v) AS j ORDER BY k, v",
    "SELECT k, s, i FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v) AS n FROM t) AS r WHERE n <= 3 ORDER BY k, v",
    "SELECT sum(i - before) AS d, count(before) AS n FROM (SELECT i, lag(i) OVER (PARTITION BY k ORDER BY v) AS before, s FROM t) AS r WHERE s <> ''",
    "SELECT max(length(s) + three) AS m, sum(three) AS n FROM (SELECT s, sum(v) OVER (PARTITION BY k ORDER BY v ROWS 2 PRECEDING) AS three FROM t) AS r",
])
def test_they_do_not_keep_the_partition(tmp_path, threads, query):
    """All rows but one are in one partition, with about 6 MB. One thread used to keep it as a whole."""
    table = pa.table({"k": [0] * (ROWS - 1) + [1], "v": [i * 7919 % ROWS for i in range(ROWS)], "i": range(ROWS), "s": [f"row {i} " + "x" * 300 for i in range(ROWS)]})
    with make_runtime(cpu_threads=threads, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=1000)))
        session.register("few", pa.table({"v": [0, 1, 2]}))
        want = pa.table(session.sql(query).collect())
        assert pa.table(session.sql(query).collect(memory_limit="2 MiB")).equals(want)

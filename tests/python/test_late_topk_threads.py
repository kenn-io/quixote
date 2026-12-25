"""Top-K that fetches the other columns of its rows afterwards, on more threads than the file has row groups. The threads
share the rows of a group, so rows at the places where two of them meet must neither be lost nor come twice."""
import os
import random
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS = 280_000  # The threads share only groups of more than 65,536 rows.


def _table():
    r = random.Random(5)
    order = list(range(ROWS))
    r.shuffle(order)
    # A group of 280,000 or 140,000 rows in 2 to 5 parts: the best rows of `edge` lie around each place where two parts meet.
    meets = {size * i // parts + d + begin for size in (ROWS, ROWS // 2) for begin in range(0, ROWS, size)
             for parts in range(1, 6) for i in range(parts + 1) for d in range(-2, 3)}
    text = [None if i % 11 == 0 else f"row {i} " + "x" * (i % 17) for i in range(ROWS)]
    return pa.table({
        "id": pa.array(range(ROWS), pa.int64()),
        "k": pa.array(order, pa.int64()),
        "ties": pa.array([v % 50 for v in order], pa.int32()),
        "edge": pa.array([-1 if i in meets else i % 1000 for i in range(ROWS)], pa.int64()),
        "text": pa.array(text),
        "word": pa.array([None if i % 7 == 0 else f"w{i % 40}" for i in range(ROWS)]),
        "flag": pa.array([None if i % 13 == 0 else i % 3 == 0 for i in range(ROWS)]),
        "price": pa.array([None if i % 17 == 0 else Decimal(i % 9973).scaleb(-2) for i in range(ROWS)], pa.decimal128(12, 2)),
        "x": pa.array([None if i % 5 == 0 else i * 0.25 for i in range(ROWS)], pa.float64()),
    })


@pytest.fixture(scope="module")
def table():
    return _table()


@pytest.mark.parametrize("index", [False, True])
@pytest.mark.parametrize("group", [ROWS, ROWS // 2])
@pytest.mark.parametrize("codec, dictionary", [("snappy", True), ("zstd", False)])
def test_threads_share_the_rows_of_a_group(tmp_path, table, index, group, codec, dictionary):
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, row_group_size=group, data_page_size=2000, write_batch_size=128, write_page_index=index, compression=codec,
                   use_dictionary=dictionary)
    queries = [f"SELECT * FROM {{t}} ORDER BY {order} LIMIT {limit}" for order in ("k DESC", "ties, text DESC", "edge, id DESC")
               for limit in (1, 150)]
    # So many rows are only worth a second pass if the scan cannot leave out rows in the first.
    queries += [f"SELECT * FROM {{t}} ORDER BY {order} LIMIT 1500" for order in ("k + 1 DESC", "ties + 1, word, id DESC", "edge + 1, id DESC")]
    queries += ["SELECT * FROM {t} WHERE id > 279000 ORDER BY k LIMIT 20", "SELECT * FROM {t} WHERE word = 'w3' ORDER BY k LIMIT 20 OFFSET 30"]
    with make_runtime(cpu_threads=5, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("memory", table)
        session.register("file", str(path))
        for query in queries:
            expected = pa.table(session.sql(query.format(t="memory")).collect())
            for contexts in (2, 5):
                result = session.sql(query.format(t="file")).collect(max_contexts=contexts, profile=True)
                assert pa.table(result).equals(expected), (query, contexts)
                assert "Fetch" in [op["name"] for op in result.profile.operators]

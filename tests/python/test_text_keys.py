# SPDX-License-Identifier: MIT
"""GROUP BY on text columns of Parquet files, whose dictionaries a scan can hand over in place of the text.

The same query over the same table in memory gives the expected groups. The layouts decide which rows come as
numbers of dictionary entries and which as text, often both in one column.
"""

import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 12_000
LAYOUTS = {
    "one_dictionary": {},
    # The writer gives up the dictionary after some pages.
    "ends_early": {"dictionary_pagesize_limit": 400, "data_page_size": 500},
    "many_row_groups": {"row_group_size": 900, "data_page_size": 300},
    "version_2_pages": {"data_page_version": "2.0", "row_group_size": 5_000, "compression": "zstd"},
    "plain": {"use_dictionary": False},
}


def table(kind):
    rng = random.Random(1)

    def column(entries, text, nulls):
        values = [None if rng.random() < nulls else text(rng.randrange(entries)) for _ in range(ROWS)]
        return pa.array([v if v is None or kind != pa.binary() else v.encode() for v in values], kind)

    return pa.table({
        "few": column(6, lambda i: ["", "a", "bb", "a long name", "Bb", "a "][i], 0.1),
        "many": column(700, lambda i: f"customer {i}", 0.02),
        "byte": column(3, lambda i: "ANR"[i], 0),
        "flag": column(2, lambda i: "FO"[i], 0),
        "late": pa.array([str(i % 4) if i < ROWS // 2 else f"row {i}" for i in range(ROWS)]).cast(kind),
        "n": pa.array([rng.randrange(5) for _ in range(ROWS)], pa.int32()),
        "x": [rng.randrange(1000) for _ in range(ROWS)],
    })


AGGREGATES = "count(*) AS c, sum(x) AS s, min(x) AS a, avg(x) AS m"
QUERIES = [
    *(f"SELECT {keys}, {AGGREGATES} FROM t GROUP BY {keys}" for keys in (
        "few", "many", "late", "few, many", "n, few", "many, n, few", "byte, flag", "byte, few")),
    # The scan can filter on the entries, or on another column.
    "SELECT few, count(*) AS c FROM t WHERE few <> '' GROUP BY few",
    "SELECT few, count(*) AS c FROM t WHERE few IS NULL OR x < 100 GROUP BY few",
    "SELECT many, count(*) AS c FROM t WHERE x < 400 AND n = 2 GROUP BY many",
    "SELECT many, sum(x) AS s FROM t WHERE x = 7 GROUP BY many",
    "SELECT many, count(*) AS c FROM t WHERE x < 0 GROUP BY many",
    # These need the text for something else too.
    "SELECT few, min(few) AS a, count(few) AS c FROM t GROUP BY few",
    "SELECT few, count(DISTINCT many) AS d, count(DISTINCT n) AS e FROM t GROUP BY few",
    "SELECT few, arg_max(many, x * 100 + n) AS a FROM t GROUP BY few",
    "SELECT DISTINCT few, byte FROM t",
    "SELECT many, count(*) AS c FROM t GROUP BY many HAVING count(*) > 20",
    "SELECT many, count(*) AS c FROM t GROUP BY many ORDER BY c DESC, many LIMIT 9",
    "SELECT many, count(*) AS c FROM t GROUP BY many ORDER BY many LIMIT 5 OFFSET 3",
    "SELECT few, sum(c) AS s FROM (SELECT few, many, count(*) AS c FROM t GROUP BY few, many) AS q GROUP BY few",
]


@pytest.mark.parametrize("kind", [pa.string(), pa.large_string(), pa.binary()], ids=str)
@pytest.mark.parametrize("layout", LAYOUTS)
def test_the_same_groups_as_from_memory(layout, kind, tmp_path):
    data = table(kind)
    pq.write_table(data, tmp_path / "t.parquet", **{"compression": "none", **LAYOUTS[layout]})
    for contexts in (1, 3):
        with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as memory, qe.Session(runtime) as file:
            memory.register("t", data)
            file.register("t", file.scan_parquet(str(tmp_path / "t.parquet")))
            for query in QUERIES:
                if kind == pa.binary():
                    query = query.replace("''", "CAST('' AS BLOB)")
                expected, found = (
                    [tuple(row.values()) for row in pa.table(session.sql(query).collect()).to_pylist()]
                    for session in (memory, file)
                )
                if "ORDER BY" not in query:
                    expected, found = sorted(expected, key=repr), sorted(found, key=repr)
                assert found == expected, query


def test_text_that_is_not_utf8_is_refused(tmp_path):
    # The dictionary is checked before any of its entries is used.
    data = pa.table({"s": pa.array([b"ok", b"\xff\xfe"] * 100, pa.binary())})
    schema = pa.schema([("s", pa.string())])
    broken = pa.table([pa.Array.from_buffers(pa.string(), 200, data["s"].chunk(0).buffers())], schema=schema)
    pq.write_table(broken, tmp_path / "t.parquet", store_schema=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", session.scan_parquet(str(tmp_path / "t.parquet")))
        with pytest.raises(ValueError, match="UTF-8"):
            session.sql("SELECT s, count(*) AS c FROM t GROUP BY s").collect()

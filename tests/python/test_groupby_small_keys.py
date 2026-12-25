# SPDX-License-Identifier: MIT
"""GROUP BY with keys that take few values, which finds the group of a row by its place in a table."""

import random
from collections import defaultdict
from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

KEYS = {
    "text": lambda row: row["s"],
    "byte": lambda row: row["b"],
    "small": lambda row: row["n"],
    "year(day)": lambda row: row["day"] and row["day"].year,
    "month(day)": lambda row: row["day"] and row["day"].month,
    "small % 3 = 0": lambda row: None if row["n"] is None else row["n"] % 3 == 0,
}


@pytest.mark.parametrize(
    "keys",
    [["text", "byte"], ["year(day)", "month(day)"], ["small", "text"], ["byte", "small % 3 = 0", "text", "month(day)"]],
    ids=", ".join,
)
@pytest.mark.parametrize("where", ["", " WHERE v % 3 <> 0"], ids=["all rows", "some rows"])
def test_groups_of_a_parquet_file(tmp_path, keys, where):
    r = random.Random(len(keys))
    some = lambda value: None if r.random() < 0.1 else value  # noqa: E731
    rows = [
        {
            "s": some(f"text {(i // 1500 + r.randrange(4)) % 9}"),  # Other entries in each part of the file.
            "b": some("NRA"[r.randrange(3)]),
            "n": some(r.randrange(-3, 9) if i < 4000 else r.randrange(400)),
            "day": some(date(1994 + i // 2000, 1, 1) + timedelta(days=r.randrange(700))),
            "v": r.randrange(100),
        }
        for i in range(6000)
    ]
    expected = defaultdict(lambda: [0, 0])
    for row in rows:
        if where and row["v"] % 3 == 0:
            continue
        group = expected[tuple(KEYS[k](row) for k in keys)]
        group[0] += 1
        group[1] += row["v"]
    table = pa.table({name: [row[key] for row in rows] for name, key in zip(["text", "byte", "small", "day", "v"], ["s", "b", "n", "day", "v"])})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, row_group_size=1500)
    with make_runtime(cpu_threads=2, memory_limit="1 GiB") as runtime, qe.Session(runtime) as session:
        session.register("t", session.scan_parquet(str(path)))
        listed = ", ".join(f"{k} AS k{i}" for i, k in enumerate(keys))
        by = ", ".join(str(i + 1) for i in range(len(keys)))
        result = pa.table(session.sql(f"SELECT {listed}, count(*) AS c, sum(v) AS s FROM t{where} GROUP BY {by}").collect())
    columns = [column.to_pylist() for column in result.columns]
    got = {row[: len(keys)]: [row[-2], int(row[-1])] for row in zip(*columns)}
    assert len(got) == result.num_rows and got == dict(expected)


@pytest.mark.parametrize("limit", [768, 896, 1024, 1100, 1280, 1408])
def test_a_table_never_uses_up_the_memory(limit):
    # The groups alone fit into the smallest limit. A table with a place for each combination would not, or would leave
    # too little for them.
    a = [i % 1023 for i in range(32_768)]
    small = [x % 7 for x in a]
    table = pa.table({"a": pa.array(a, pa.int32()), "b": pa.array(small, pa.int32()), "c": pa.array(small, pa.int32())})
    with (
        make_runtime(cpu_threads=1, memory_limit="1 GiB") as runtime,
        qe.Session(runtime, query_memory_limit=f"{limit} KiB") as session,
    ):
        session.register("t", table)
        result = session.sql("SELECT a, b, c, count(*) AS n FROM t GROUP BY a, b, c").collect(max_contexts=1)
        assert result.num_rows == 1023

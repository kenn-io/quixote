# SPDX-License-Identifier: MIT
"""GROUP BY on a text column of a Parquet file, under limits that are close to what each query needs.

A dictionary holds each text once, however many rows have it. What a grouping can add to its own memory
follows from the texts, so a wrong account of them shows here as an error, or as a query over its limit.
"""

from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 60_000


def coded(texts, codes):
    return pa.DictionaryArray.from_arrays(pa.array(codes, pa.int32()), pa.array(texts))


def few_long():
    return {"s": coded([f"{i:04}" * 500 for i in range(20)], [i % 20 for i in range(ROWS)])}


def few_short():
    return {"s": coded([f"value {i}" for i in range(7)], [i % 7 for i in range(ROWS)])}


def two_keys():
    return {
        "s": coded([f"{i:03}" * 100 for i in range(30)], [i % 30 for i in range(ROWS)]),
        "u": coded([f"{i:02}" * 200 for i in range(11)], [i % 11 for i in range(ROWS)]),
    }


def all_different():
    return {"s": pa.array([f"key {i * 7919 % 1_000_003:07} {i % 10}" for i in range(ROWS)])}


def starts_with_few():
    # The writer gives up the dictionary in the middle of the column, so later pages hold plain text.
    return {"s": pa.array([f"{i % 50:03}" * 40 if i < ROWS // 2 else f"{i % 5000:04}" * 30 for i in range(ROWS)])}


# The data, how it is written, a filter, and the KiB that the query needs: with one and with three contexts, and
# the same with a directory to spill to. With a copy of the text for every row, few_long would need 39,700. The
# least two limits are twice the need, because there the containers of each standard library make a difference.
CASES = {
    "few_long": (few_long, {"row_group_size": 20_000}, None, (470, 1_390, 470, 1_390)),
    "few_short": (few_short, {"row_group_size": 20_000}, None, (355, 1_050, 64, 132)),
    "two_keys": (two_keys, {"row_group_size": 20_000}, None, (840, 2_460, 300, 330)),
    "all_different": (all_different, {"row_group_size": 20_000}, None, (5_840, 12_760, 1_650, 2_350)),
    "a_few_rows_of_many": (all_different, {"row_group_size": ROWS}, 6000, (3_620, 3_640, 3_280, 3_270)),
    "starts_with_few": (starts_with_few, {"row_group_size": ROWS}, None, (3_830, 3_840, 1_690, 1_500)),
}


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    folder, made = tmp_path_factory.mktemp("text"), {}

    def file(name):
        if name not in made:
            make, options, *_ = CASES[name]
            table = pa.table({**make(), "x": range(ROWS)})
            pages = 20_000 if name == "starts_with_few" else 1 << 26
            pq.write_table(table, folder / name, dictionary_pagesize_limit=pages, store_schema=False, **options)
            made[name] = str(folder / name), table.to_pydict()
        return made[name]

    return file


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("contexts", [1, 3])
@pytest.mark.parametrize("name", CASES)
def test_the_limit_that_a_query_needs(files, tmp_path, name, contexts, spill):
    path, data = files(name)
    _, _, every, limits = CASES[name]
    keys = [c for c in data if c != "x"]
    where = f" WHERE x % {every} = 7" if every else ""
    rows = [i for i in range(ROWS) if not every or i % every == 7]
    expected = Counter(tuple(data[k][i] for k in keys) for i in rows)
    options = {"spill_directory": str(tmp_path)} if spill else {}
    # A tenth more, and a fifth where three contexts take turns in spilling.
    limit = limits[2 * spill + (contexts > 1)] * 1024 * (12 if spill and contexts > 1 else 11) // 10
    with (
        make_runtime(cpu_threads=contexts, memory_limit="1 GiB", **options) as runtime,
        qe.Session(runtime, query_memory_limit=limit) as session,
    ):
        session.register("t", session.scan_parquet(path))
        names = ", ".join(keys)
        out = pa.table(session.sql(f"SELECT {names}, count(*) AS c FROM t{where} GROUP BY {names}").collect())
    assert out.num_rows == len(expected)
    assert {tuple(r[k] for k in keys): r["c"] for r in out.to_pylist()} == expected

# SPDX-License-Identifier: MIT
"""Files of Arrow before version 12, whose data pages of version 2 have wrong numbers in their headers. See the script that wrote
this one, tests/fixtures/parquet/arrow_11.py."""
from pathlib import Path

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")

PATH = Path(__file__).parents[1] / "fixtures" / "parquet" / "arrow-11-v2-pages.parquet"
ROWS = range(60)
WANT = {
    "i": list(ROWS),
    "flag": [i % 3 == 0 if i % 4 else None for i in ROWS],
    "pair": [{"a": i, "b": f"b{i % 5}" if i % 3 else None} if i % 7 else None for i in ROWS],
    "numbers": [[j if j % 4 else None for j in range(i % 6)] if i % 9 else None for i in ROWS],
    "texts": [[f"{i}-{j}" for j in range(20 if i == 30 else i % 3)] for i in ROWS],
}


@pytest.mark.parametrize("column", WANT)
def test_each_column(column):
    assert pa.table(qe.scan_parquet(PATH, columns=[column]).collect()).to_pydict() == {column: WANT[column]}


def test_rows_that_a_condition_leaves():
    with qe.Session() as session:
        session.register("t", session.scan_parquet(PATH))
        got = pa.table(session.sql("SELECT * FROM t WHERE i BETWEEN 28 AND 31 OR i = 59 ORDER BY i").collect()).to_pydict()
        assert got == {name: [values[i] for i in (28, 29, 30, 31, 59)] for name, values in WANT.items()}
        counts = pa.table(session.sql("SELECT count(*) AS n, count(flag) AS flags, count(pair.b) AS b, sum(len(texts))::BIGINT AS texts FROM t").collect()).to_pylist()
        assert counts == [{"n": 60, "flags": 45, "b": 34, "texts": 80}]

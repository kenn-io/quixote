"""A text of more than 2 GiB fails the query, but only if the query needs its row."""

import struct

import pyarrow as pa
import pytest
import quixote as qe

ROWS = 40


@pytest.fixture(scope="module")
def table():
    # The last text has 1.1 GiB. Nobody reads its zeros, so they take no memory.
    ends = [2 * i for i in range(ROWS)]
    ends.append(ends[-1] + (1100 << 20))
    buffers = [None, pa.py_buffer(struct.pack(f"<{ROWS + 1}i", *ends)), pa.py_buffer(bytes(ends[-1]))]
    fits = [True] * (ROWS - 1) + [False]
    return pa.table(
        {
            "i": range(ROWS),
            "g": [i % 3 for i in range(ROWS)],
            "fits": fits,
            "kind": [1 if x else 2 for x in fits],
            "short": ["q"] * ROWS,
            "s": pa.Array.from_buffers(pa.string(), ROWS, buffers),
        }
    )


def collect(table, sql):
    with qe.Session() as session:
        session.register("t", table)
        return pa.table(session.sql(sql).collect())


# Nearly all rows take the arm with the text. It is then computed for all of them at once.
@pytest.mark.parametrize(
    "value",
    [
        "CASE WHEN fits THEN byte_length(s || s) END",
        "CASE WHEN NOT fits THEN NULL ELSE byte_length(s || s) END",
        "CASE kind WHEN 1 THEN byte_length(s || s) WHEN 2 THEN NULL END",
        "CASE WHEN i = 0 THEN 4 WHEN fits THEN byte_length(s || s) END",
        "CASE WHEN fits THEN byte_length(upper(s || s)) END",
        "nullif(byte_length(CASE WHEN fits THEN s || s ELSE short END), 1)",
        "nullif(coalesce(CASE WHEN fits THEN NULL ELSE 1 END, byte_length(s || s)), 1)",
    ],
)
def test_a_row_that_is_left_out_does_not_fail(table, value):
    assert collect(table, f"SELECT {value} AS v FROM t ORDER BY i")["v"].to_pylist() == [4] * (ROWS - 1) + [None]


def test_a_grouping_leaves_the_row_out(table):
    rows = [4 * len([i for i in range(ROWS - 1) if i % 3 == g]) for g in range(3)]
    for key in ("g", "struct_pack(g := g)", "[g]"):
        for total in ("sum(CASE WHEN fits THEN x END)", "sum(x) FILTER (WHERE fits)"):
            sql = f"SELECT min(g) AS g, {total} AS v FROM (SELECT g, {key} AS k, fits, byte_length(s || s) AS x FROM t) GROUP BY k ORDER BY g"
            assert collect(table, sql)["v"].to_pylist() == rows


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT s || s FROM t",
        "SELECT byte_length(upper(s || s)) FROM t",
        "SELECT CASE WHEN i >= 0 THEN byte_length(s || s) END FROM t",
        "SELECT CASE WHEN fits THEN short ELSE s || s END FROM t",
        "SELECT i FROM t WHERE s || s = 'x'",
        "SELECT i FROM t WHERE s || s IS NULL",
        "SELECT count(s || s) FROM t",
        "SELECT g, max(s || s) FROM t GROUP BY g",
        "SELECT count(DISTINCT s || s) FROM t",
        "SELECT s || s, count(*) FROM t GROUP BY 1",
        "SELECT i FROM t ORDER BY s || s",
        "SELECT i, lag(s || s) OVER (ORDER BY i) FROM t",
        "SELECT t.i FROM t LEFT JOIN (SELECT 'q' AS y) AS u ON t.s || t.s = u.y",
        "SELECT i FROM t WHERE s || s IN (SELECT short FROM t)",
    ],
)
def test_a_row_that_counts_fails(table, sql):
    with pytest.raises(qe.ResourceLimitError, match="concatenated text exceeds the output offset limit"):
        collect(table, sql)

# SPDX-License-Identifier: MIT
"""A computed value that a query uses several times is computed once for each batch."""
import pyarrow as pa
import pytest

import quixote as qe

ROWS = 40_000
HOST = "regexp_replace(s, '^https?://([^/]+)/.*$', '\\1')"


@pytest.fixture(scope="module")
def table():
    return pa.table({
        "x": pa.array(range(ROWS)),
        "g": pa.array([i % 5 for i in range(ROWS)]),
        "s": pa.array([None if i % 11 == 0 else f"https://host{i % 97}.example/{i}" for i in range(ROWS)]),
    })


def rows(sql, table, *, threads=1, limit="64 MiB"):
    with qe.Runtime(cpu_threads=threads, memory_limit="1 GiB") as rt, qe.Session(rt, query_memory_limit=limit) as s:
        s.register("t", table)
        return [tuple(row.values()) for row in pa.table(s.sql(sql).collect()).to_pylist()]


def test_by_group_with_a_filter(table):
    # Each arm of the CASE sees other rows than the outputs, and both use the repeated part.
    sql = f"""SELECT g, max(h) AS a, min(h) AS b, sum(CASE WHEN x % 3 = 0 THEN length(h) ELSE -length(h) END) AS c
              FROM (SELECT x, g, {HOST} AS h FROM t) AS q WHERE h <> 'host7.example' GROUP BY g ORDER BY g"""
    expected = []
    for g in range(5):
        kept = [(i, f"host{i % 97}.example") for i in range(g, ROWS, 5) if i % 11 and i % 97 != 7]
        hosts = [h for _, h in kept]
        expected.append((g, max(hosts), min(hosts), sum(len(h) if i % 3 == 0 else -len(h) for i, h in kept)))
    assert rows(sql, table, threads=4) == expected


def test_an_error_in_a_repeated_part_counts_only_where_it_is_used(table):
    part = "(SELECT x, 100 % (x - 17) AS r FROM t) AS q"
    assert rows(f"SELECT max(CASE WHEN x > 17 THEN r END) AS a, min(CASE WHEN x > 17 THEN r END) AS b FROM {part}",
                table) == [(100, 0)]
    with pytest.raises(ValueError, match="division by zero"):
        rows(f"SELECT max(CASE WHEN x > 17 THEN r END) AS a, min(r) AS b FROM {part}", table)


def test_casts_of_two_lists_do_not_share_their_elements():
    # Both casts turn the elements into text in the same way. With one element for each row, the
    # elements of a batch are also as many as its rows.
    table = pa.table({"a": pa.array([[i] for i in range(100)]), "b": pa.array([[i * 1000] for i in range(100)])})
    expected = [([str(i)], [str(i * 1000)], [str(i)], [str(i * 1000)]) for i in range(100)]
    assert rows("SELECT CAST(a AS VARCHAR[]) AS a, CAST(b AS VARCHAR[]) AS b, CAST(a AS VARCHAR[]) AS c, "
                "CAST(b AS VARCHAR[]) AS d FROM t", table) == expected


# Without kept results these need 520 KiB, or 670 with groups, and 2.6 or 2.8 MiB for text.
@pytest.mark.parametrize("grouped", [False, True])
@pytest.mark.parametrize("part,functions,limit", [
    ("x * {} % 1000", ("sum", "max"), "800 KiB"),
    ("upper(substr(s, {}))", ("min", "max"), "3300 KiB"),
])
def test_ten_repeated_results_fit_a_tight_limit(table, part, functions, limit, grouped):
    # Every result is needed again after all others.
    outputs = ", ".join(f"{f}(v{i}) AS {f}{i}" for f in functions for i in range(10))
    inner = ", ".join(f"{part.format(i + 3)} AS v{i}" for i in range(10))
    sql = f"SELECT {outputs} FROM (SELECT g, {inner} FROM t) AS q" + (" GROUP BY g ORDER BY g" if grouped else "")
    assert rows(sql, table, limit=limit) == rows(sql, table)

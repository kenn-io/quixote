# SPDX-License-Identifier: MIT
"""unnest: a declared key, the order of elements over threads, plans and parameters. The answers are in tests/sql_templates/unnest.py and
tests/sql/lists/unnest.test."""

import datetime
import importlib.util
from pathlib import Path

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

INTS = pa.list_(pa.int32())
T = pa.table({"id": pa.array([1, 2], pa.int32()), "l": pa.array([[1, 2], []], INTS)})


def test_a_declared_key_changes_no_answer():
    """SQL has no way to declare one, so each query of the template runs with and without it. unnest() can repeat a row, and then the key is
    not unique any more."""
    path = Path(__file__).parents[1] / "sql_templates/unnest.py"
    spec = importlib.util.spec_from_file_location("unnest_queries", path)
    template = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(template)
    with qe.Session() as session:
        for statement in template.SETUP:
            session.execute(statement)
        rows = pa.table(session.sql("SELECT * FROM t").collect())
        for query in [*template.ITEMS, *template.FROM, *template.OUTER, *template.ROWS, *template.GROUPED, *template.KEYED]:
            answers = []
            for key in ("id", None):
                session.register("t", rows, primary_key=key)
                answers.append(sorted(map(repr, pa.table(session.sql(query).collect()).to_pylist())))
            assert answers[0] == answers[1], query


@pytest.mark.parametrize("threads", [1, 8])
def test_first_and_last_go_by_the_place_of_the_element(threads):
    """Many rows have the same time. One list is long, so that the batches behind it are done before it."""
    rows = [{"g": k % 3, "t": k // 200, "l": [1000 * k + j for j in range(5000 if k == 70 else k % 4)]} for k in range(400)]
    kind = pa.schema([("g", pa.int64()), ("t", pa.int64()), ("l", pa.list_(pa.int64()))])
    table = pa.Table.from_batches(pa.Table.from_pylist(rows, kind).to_batches(max_chunksize=3))
    ends = []
    for g in range(3):
        flat = [(r["t"], x) for r in rows if r["g"] == g for x in r["l"]]
        ends.append({"g": g, "a": min(flat, key=lambda row: row[0])[1], "b": max(reversed(flat), key=lambda row: row[0])[1]})
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        for _ in range(20):
            session.register("s", session.from_arrow(table.to_reader()))
            query = "SELECT g, first(x ORDER BY t) AS a, last(x ORDER BY t) AS b FROM s, unnest(l) AS u(x) GROUP BY g ORDER BY g"
            assert session.sql(query).collect().to_arrow().to_pylist() == ends


def test_a_condition_on_the_table_alone_runs_before_it():
    session = qe.Session()
    session.register("t", T)
    plan = session.sql("SELECT x FROM t, unnest(l) AS u(x) WHERE id = 1 AND x = 2").explain()
    first = plan.index("unnest")
    assert plan.count("filter") == 2 and plan.index("filter") < first < plan.rindex("filter")


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    day = datetime.date(2020, 1, 2)
    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        assert cur.adbc_prepare("SELECT coalesce(unnest([?]), DATE '2024-01-01')").types == [pa.date32()]
        assert cur.adbc_prepare("SELECT unnest([?, 1::BIGINT])").types == [pa.int64()]
        assert cur.adbc_prepare("SELECT unnest([?])").types == [pa.int32()]
        for value, expected in ((day, day), (None, datetime.date(2024, 1, 1))):
            cur.execute("SELECT coalesce(unnest([?]), DATE '2024-01-01')", (value,))
            assert cur.fetchall() == [(expected,)]


@pytest.mark.parametrize(
    ("query", "kind"),
    [
        ("SELECT id, unnest(?) FROM p", INTS),
        ("SELECT * FROM unnest(?) AS u(x)", INTS),
        ("SELECT id, x FROM p LEFT JOIN unnest(?) AS u(x) ON true", INTS),
        ("SELECT id, x FROM p LEFT JOIN unnest(?) AS u(x) ON x > 1", INTS),
        ("SELECT unnest(?) + 1", INTS),
        ("SELECT id, x FROM p LEFT JOIN unnest(l) AS u(x) ON x > ?", pa.int32()),
        ("SELECT id, x FROM p LEFT JOIN unnest([?, 1]) AS u(x) ON x = id", pa.int64()),
        ("SELECT id, (SELECT max(x) FROM unnest([l[1], ?]) AS u(x)) FROM p", pa.int32()),
        ("SELECT id, (SELECT count(*) FROM unnest(p.l) AS u(x) WHERE x > ?) FROM p", pa.int32()),
        ("SELECT id, (SELECT max(x) FROM unnest(l[?:]) AS u(x)) FROM p", pa.int64()),
        ("SELECT id FROM p WHERE ? IN (SELECT x FROM unnest(p.l) AS u(x))", pa.int32()),
        ("SELECT coalesce(unnest([?]), 5)", pa.int64()),
    ],
)
def test_a_parameter_in_every_place(query, kind):
    """It is said to have a type that fits, a NULL can be bound to it, and a wrong type fails."""
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE p (id INTEGER, l INTEGER[])")
        cursor.execute("INSERT INTO p VALUES (1, [1, 2]), (2, NULL), (3, [])")
        assert cursor.adbc_prepare(query).types == [kind]
        cursor.execute(query, (None,))
        cursor.fetchall()
        if kind != INTS:
            cursor.execute(query, (2,))
            cursor.fetchall()
        with pytest.raises(connection.ProgrammingError):
            cursor.execute(query, ("a",))

"""Which tables the names in ON belong to: those of its own join, and never one that is joined later."""
import datetime as dt

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLES = {
    "a": pa.table({"k": pa.array([1, 2, 3, None], pa.int64()), "x": pa.array([1, 1, 0, 1], pa.int64())}),
    "b": pa.table({"k": pa.array([1, 2, 3, 3], pa.int64()), "w": pa.array([5, 6, 7, None], pa.int64()),
                   "s": pa.array([{"f": 1}, {"f": 2}, {"f": 3}, None])}),
    "t": pa.table({"k": pa.array([1, 2, 3], pa.int64()), "v": pa.array([6, 7, 8], pa.int64()),
                   "w": pa.array([1, 2, 3], pa.int64()), "s": pa.array([{"f": 7}, {"f": 8}, {"f": 9}])}),
    "u": pa.table({"k": pa.array([1, 2], pa.int64()), "z": pa.array([5, 9], pa.int64())}),
    "old": pa.table({"k": pa.array([1, 2, 3], pa.int64()), "current_date": [dt.date(1990, 1, 1)] * 3,
                     "current_timestamp": [dt.datetime(1990, 1, 1)] * 3}),
}


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table)
        yield s


@pytest.fixture(scope="module")
def db():
    import duckdb

    with duckdb.connect(config={"threads": 1}) as con:
        for name, table in TABLES.items():
            con.register(name, table)
        yield con


# Here b.w and b.s are meant. The table t has columns of the same names, but no part in that join.
CONDITIONS = [
    "w > 5",
    "s.f > 1",
    "(w = 5 OR w = x + 6)",
    "w IN (6, 7)",
    "w IN (SELECT z FROM u)",
    "w IN (SELECT z FROM u WHERE u.k = x)",
    "x = (SELECT count(*) FROM u WHERE u.z = w)",
    "EXISTS (SELECT 1 FROM u WHERE u.z < w)",
    "EXISTS (SELECT 1 FROM u WHERE u.z = w AND u.k = a.k)",
    "NOT EXISTS (SELECT 1 FROM u WHERE u.z = w)",
    "w >= ALL (SELECT z FROM u WHERE u.k = x)",
    "EXISTS (SELECT count(*) AS n FROM u HAVING max(u.z + w) > 15)",
]


@pytest.mark.parametrize("condition", CONDITIONS)
@pytest.mark.parametrize("tables", [
    "a JOIN b ON a.k = b.k AND {on} JOIN t ON t.k = a.k",
    "a JOIN b ON a.k = b.k AND {on}, t WHERE t.k = a.k",
    "t JOIN (a JOIN b ON a.k = b.k AND {on}) ON t.k = a.k",
    "t, a JOIN b ON a.k = b.k AND {on} WHERE t.k = a.k",
    "a JOIN b ON a.k = b.k AND {on} JOIN t ON t.k = a.k AND t.w < v AND EXISTS (SELECT 1 FROM u WHERE u.k = t.w)",
])
def test_name_in_on_belongs_to_its_own_join(session, db, tables, condition):
    sql = f"SELECT a.k, b.w FROM {tables.format(on=condition)} ORDER BY ALL"
    assert [tuple(r.values()) for r in pa.table(session.sql(sql).collect()).to_pylist()] == db.sql(sql).fetchall()


@pytest.mark.parametrize("condition, name", [
    ("v > 6", "v"),
    ("t.v > 6", "t.v"),
    ("v IN (SELECT z FROM u)", "v"),
    ("EXISTS (SELECT 1 FROM u WHERE u.z < v)", "v"),
    ("a.k IN (SELECT u.k FROM u WHERE u.z = t.v)", "t.v"),
    ("(SELECT max(z) FROM u WHERE u.k = v) > 1", "v"),
])
@pytest.mark.parametrize("tables", [
    "a JOIN b ON a.k = b.k AND {on} JOIN t ON t.k = a.k",
    "a JOIN b ON a.k = b.k AND {on}, t WHERE t.k = a.k",
])
def test_on_cannot_name_a_table_that_is_joined_later(session, tables, condition, name):
    with pytest.raises(ValueError, match=f"unknown column: {name}"):
        session.sql(f"SELECT a.k FROM {tables.format(on=condition)}")


# Only the table before the comma has v. PostgreSQL refuses this, and DuckDB takes it. With two such
# tables, the nearest one counts.
@pytest.mark.parametrize("tables", [
    "t, a JOIN b ON a.k = b.k AND v > 6 WHERE t.k = a.k",
    "t, a JOIN b ON a.k = b.k AND t.w > 1 WHERE t.k = a.k",
    "t JOIN (b JOIN (a JOIN u ON a.k = u.k AND w = 6) ON b.k = a.k) ON t.k = a.k",
    "t, b JOIN (a JOIN u ON a.k = u.k AND w = 6) ON b.k = a.k WHERE t.k = a.k",
])
def test_on_can_name_a_table_before_it(session, db, tables):
    sql = f"SELECT a.k FROM {tables} ORDER BY ALL"
    rows = [r[0] for r in db.sql(sql).fetchall()]
    assert rows and pa.table(session.sql(sql).collect())["k"].to_pylist() == rows


@pytest.mark.parametrize("subquery", [
    "SELECT 1 FROM u WHERE u.z < v", "SELECT 1 FROM u WHERE u.k = t.w", "SELECT z AS v FROM u GROUP BY z HAVING max(v) > 1",
])
def test_subquery_in_on_cannot_name_a_table_before_it(session, subquery):
    with pytest.raises(NotImplementedError, match="in ON from a table before its join; move the condition|both an alias"):
        session.sql(f"SELECT a.k FROM t, a JOIN b ON a.k = b.k AND EXISTS ({subquery}) WHERE t.k = a.k")


# The two ways out that the error names. The second statement loses rows of u if WHERE has the condition.
@pytest.mark.parametrize("before, after", [
    ("t, a JOIN b ON a.k = b.k AND {on} WHERE t.k = a.k", "t, a JOIN b ON a.k = b.k WHERE t.k = a.k AND {on}"),
    ("u LEFT JOIN (t JOIN (a JOIN b ON a.k = b.k AND {on}) ON t.k = a.k) ON u.k = b.k",
     "u LEFT JOIN (t JOIN (a JOIN b ON a.k = b.k) ON t.k = a.k AND {on}) ON u.k = b.k"),
])
def test_where_that_condition_can_go(session, db, before, after):
    on = "EXISTS (SELECT 1 FROM u x WHERE x.k + 1 = t.w)"
    rows = sorted(db.sql(f"SELECT a.k, b.w FROM {before.format(on=on)}").fetchall(), key=str)
    with pytest.raises(NotImplementedError, match="to the ON of the join with that table, or to WHERE if no outer join is around it"):
        session.sql(f"SELECT a.k, b.w FROM {before.format(on=on)}")
    ours = pa.table(session.sql(f"SELECT a.k, b.w FROM {after.format(on=on)}").collect()).to_pylist()
    assert rows and sorted((tuple(r.values()) for r in ours), key=str) == rows


# The table before the comma could be meant by another reading of the same name.
@pytest.mark.parametrize("before, condition", [
    ("(SELECT k, z AS f FROM u) s", "EXISTS (SELECT 1 FROM u WHERE u.k = s.f)"),  # b.s has the field f
    ("(SELECT k, 100 AS w FROM t) b2", "EXISTS (SELECT 1 FROM u WHERE u.z = w)"),
    ("old", "EXISTS (SELECT 1 FROM u WHERE current_date > DATE '2000-01-01')"),
])
def test_subquery_in_on_reads_its_own_join(session, db, before, condition):
    sql = f"SELECT a.k, b.w FROM {before}, a JOIN b ON a.k = b.k AND {condition} ORDER BY ALL"
    rows = db.sql(sql).fetchall()
    assert rows and [tuple(r.values()) for r in pa.table(session.sql(sql).collect()).to_pylist()] == rows


# WHERE used to pass the condition to the one table whose s has fields.
@pytest.mark.parametrize("clauses", [
    "WHERE s.f > 1", "WHERE s.f > n.k", "WHERE s.f IN (SELECT k FROM u)", "WHERE EXISTS (SELECT 1 FROM u WHERE u.k = s.f)",
    "GROUP BY b.k HAVING max(s.f) > 1", "GROUP BY b.k HAVING s.f > 1", "ORDER BY s.f",
])
@pytest.mark.parametrize("other", ["x AS s", "struct_pack(g := x) AS s"])
def test_field_of_an_ambiguous_column_is_refused_in_every_clause(session, clauses, other):
    with pytest.raises(ValueError, match="ambiguous column reference: s"):
        session.sql(f"SELECT b.k FROM b JOIN (SELECT k, {other} FROM a) n ON n.k = b.k {clauses}")


# Each of these joins used to read the one table whose s has fields.
@pytest.mark.parametrize("join", ["LEFT", "RIGHT", "FULL", "SEMI", "ANTI"])
@pytest.mark.parametrize("condition", ["b.k = n.k AND s.f > 1", "n.k = s.f", "b.k = s.f"])
@pytest.mark.parametrize("tables", ["b {} JOIN {} n", "{1} n {0} JOIN b"])
def test_field_of_an_ambiguous_column_is_refused_in_every_join(session, join, condition, tables):
    with pytest.raises(ValueError, match="ambiguous column reference: s"):
        session.sql(f"SELECT 1 FROM {tables.format(join, '(SELECT k, x AS s FROM a)')} ON {condition}")


# A table called s changes nothing while it has no column f.
@pytest.mark.parametrize("s", ["(SELECT k, x AS s FROM a) s", "(SELECT k, x FROM a) s JOIN (SELECT k, x AS s FROM a) n ON n.k = s.k"])
def test_field_of_an_ambiguous_column_beside_a_table_of_that_name(session, s):
    with pytest.raises(ValueError, match="ambiguous column reference: s"):
        session.sql(f"SELECT s.f FROM {s} JOIN b ON b.k = s.k")


def test_filter_on_one_table_reaches_it_beside_a_column_of_its_name(session):
    sql = "SELECT s.k FROM (SELECT k, x AS f FROM a) s CROSS JOIN (SELECT k AS {} FROM u) o WHERE s.k + s.f > 1"
    assert session.sql(sql.format("s")).explain() == session.sql(sql.format("t")).explain()


# In DuckDB and PostgreSQL, n is a row of the inner table n here. It used to be the column n further out.
@pytest.mark.parametrize("sql", [
    "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM u AS n WHERE n IS NOT NULL)",
    "SELECT id FROM o WHERE id IN (SELECT n.k FROM u AS n WHERE n IS NOT NULL)",
    "SELECT id FROM o WHERE id > (SELECT count(*) FROM u AS n WHERE n IS NOT NULL)",
    "SELECT id FROM o, LATERAL (SELECT k FROM u AS n WHERE n IS NOT NULL AND k = id) q",
    "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM u AS n GROUP BY k HAVING count(n) > 0)",
    "SELECT o.id FROM o JOIN (u AS n JOIN u ON n.k = u.k AND n IS NOT NULL) ON o.id = u.k",
    "SELECT o.id FROM o, u AS n JOIN u ON n.k = u.k AND n IS NOT NULL WHERE o.id = u.k",
    "SELECT o.id FROM o, u AS n JOIN u ON n.k = u.k AND EXISTS (SELECT 1 FROM u WHERE n IS NOT NULL) WHERE o.id = u.k",
    "SELECT count(*) FROM u AS n WHERE n IS NOT NULL",
    "SELECT k, count(n) FROM u AS n GROUP BY k",
])
def test_table_name_is_not_a_column_further_out(session, sql):
    with pytest.raises(NotImplementedError, match="'n' is a table here"):
        session.sql(sql, tables={"o": pa.table({"id": [1, 2], "n": [None, 5]})})


# The types differ, so this equality is an expression and not a plain key.
def test_condition_in_on_and_where_is_one_join_key(session):
    one = "SELECT n.k FROM (SELECT CAST(k AS INTEGER) AS k FROM a) n JOIN b ON n.k = b.k"
    assert session.sql(f"{one} WHERE n.k = b.k").explain() == session.sql(one).explain()


def test_alias_in_a_subquery_in_on_is_not_hidden_by_a_later_table(session):
    # t.v is joined later, so v is the alias here.
    sql = ("SELECT a.k FROM a JOIN b ON a.k = b.k AND a.k IN "
           "(SELECT k FROM (SELECT k, z AS v FROM u QUALIFY row_number() OVER (ORDER BY z) < 9 AND v > 5) q) "
           "JOIN t ON t.k = a.k")
    assert pa.table(session.sql(sql).collect())["k"].to_pylist() == [2]


def test_name_that_both_sides_have_is_ambiguous(session):
    with pytest.raises(ValueError, match="ambiguous column reference: k"):
        session.sql("SELECT a.k FROM a JOIN b ON k > 1 JOIN t ON t.k = a.k")


# current_date is the column of that name only in its own join. DuckDB does the same.
@pytest.mark.parametrize("tables, rows", [
    ("a JOIN b ON a.k = b.k AND current_date > DATE '2000-01-01' JOIN old ON old.k = a.k", 4),
    ("a JOIN b ON a.k = b.k AND current_timestamp > TIMESTAMP '2000-01-01' JOIN old ON old.k = a.k", 4),
    ("old, a JOIN b ON a.k = b.k AND current_date > DATE '2000-01-01' WHERE old.k = a.k", 4),
    ("a JOIN old ON a.k = old.k AND current_date > DATE '2000-01-01'", 0),
])
def test_current_date_in_on(session, db, tables, rows):
    sql = f"SELECT a.k FROM {tables}"
    assert pa.table(session.sql(sql).collect()).num_rows == len(db.sql(sql).fetchall()) == rows


# Both tables of the join have a column s. At most one of the two has a field f.
@pytest.mark.parametrize("tables, error, message", [
    ("b JOIN (SELECT k, x AS s FROM a) n ON n.k = b.k AND {on}", ValueError, "ambiguous column reference: s"),
    ("b, (SELECT k, z AS s FROM u) m JOIN (SELECT k, x AS s FROM a) n ON n.k = m.k AND {on}",
     NotImplementedError, "'s.f' in ON from a table before its join"),
])
def test_field_of_an_ambiguous_column_is_refused(session, tables, error, message):
    with pytest.raises(ValueError, match="ambiguous column reference: s"):
        session.sql(f"SELECT n.k FROM {tables.format(on='s.f > 1')}")
    with pytest.raises(error, match=message):
        session.sql(f"SELECT n.k FROM {tables.format(on='EXISTS (SELECT 1 FROM u WHERE u.k < s.f)')}")

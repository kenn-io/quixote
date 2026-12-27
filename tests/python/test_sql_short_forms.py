"""Short forms with parameters, in DESCRIBE, EXPLAIN and COPY. The answers are in tests/sql_templates/short_forms.py."""
import datetime

import pyarrow as pa
import pytest
import quixote as qe

T = pa.table({"k": pa.array([1, 2, 3], pa.int64()), "v": pa.array([10, 20, None], pa.int64())})


@pytest.fixture
def session():
    with qe.Session() as opened:
        opened.register("t", T)
        yield opened


def test_describe_and_explain_take_a_from_first_query(session):
    assert pa.table(session.sql("DESCRIBE FROM t SELECT v").collect())["column_name"].to_pylist() == ["v"]
    one, other = (pa.table(session.sql(f"EXPLAIN {query}").collect()) for query in ("FROM t WHERE k > 1", "SELECT * FROM t WHERE k > 1"))
    assert one == other


def test_sql_insert_types_a_parameter_beside_a_star():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T.slice(0, 1), mode="create")
        cur.execute("CREATE TABLE dst (a BIGINT, b BIGINT, c DATE)")
        day = datetime.date(2024, 1, 2)
        after = "INSERT INTO dst SELECT t.*, ? FROM t"
        assert cur.adbc_prepare(after).field(0).type == pa.date32()
        cur.execute(after, (day,))
        # Between two stars the place is not known, and an integer does not become a DATE.
        cur.execute("INSERT INTO dst (a, c, b) SELECT t.* EXCLUDE (k, v), k, CAST(? AS DATE), t.* EXCLUDE (k) FROM t", (day,))
        cur.execute("SELECT * FROM dst")
        assert cur.fetchall() == [(1, 10, day), (1, 10, day)]


def test_sql_copy_takes_a_from_first_query(session, tmp_path):
    path = tmp_path / "out.parquet"
    try:
        session.execute(f"COPY (FROM t SELECT k WHERE v = 20) TO '{path.as_posix()}'")
    except NotImplementedError:
        pytest.skip("requires Parquet")
    assert pa.table(session.sql(f"FROM '{path.as_posix()}'").collect()).to_pydict() == {"k": [2]}


def test_sql_star_modifier_takes_a_parameter():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T, mode="create")
        cur.execute("SELECT * REPLACE (v + ? AS v) FROM t WHERE k = ?", (5, 2))
        assert cur.fetchall() == [(2, 25)]
        cur.execute("FROM t SELECT k + ? AS n WHERE k = ?", (5, 2))
        assert cur.fetchall() == [(7,)]
        cur.execute("SELECT 1 AS a UNION ALL BY NAME SELECT ? AS b ORDER BY a", (9,))
        assert cur.fetchall() == [(1, None), (None, 9)]

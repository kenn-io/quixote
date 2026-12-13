"""Fetch wide lookup columns only for the requested page of ranked groups."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        ids = list(range(512))
        s.register("shops", pa.table({
            "id": ids, "label": [None if i == 509 else str(i) for i in ids],
            "city": ["east", "west"] * 256, "code": ["bad"] + ["1"] * 511,
        }), primary_key=["id"])
        # The largest two totals have no shop. Both must disappear before ranking.
        s.register("sales", pa.table({
            "shop": ids * 2 + [999, None], "amount": ids * 2 + [9000, 8000],
        }))
        yield s
        assert runtime.stats()["working_live_bytes"] == 0


def test_fetch_lookup_page_after_removing_missing_keys(session):
    result = session.sql("""
        SELECT label AS name, sum(amount) AS total, city
        FROM sales JOIN shops ON shop = id
        GROUP BY id, label, city ORDER BY 2 DESC, id LIMIT 2 OFFSET 1
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "name": ["510", None], "total": [1020, 1018], "city": ["east", "west"],
    }
    joins = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    assert joins[-1]["build_rows"] == 2
    assert joins[-1]["rows_out"] == 2


def test_sort_by_payload_and_alias(session):
    result = session.sql("""
        SELECT id, label AS name, city, code, count(*) AS n
        FROM shops JOIN sales ON id = shop
        GROUP BY id, label, city, code ORDER BY name NULLS FIRST, id LIMIT 3
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "id": [509, 0, 1], "name": [None, "0", "1"], "city": ["west", "east", "west"],
        "code": ["1", "bad", "1"], "n": [2, 2, 2],
    }
    joins = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    assert joins[-1]["build_rows"] == 3


def test_narrow_lookup_reads_shops_once(session):
    result = session.sql("""
        SELECT label, sum(amount) AS total FROM sales JOIN shops ON shop = id
        GROUP BY id, label ORDER BY total DESC LIMIT 1
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {"label": ["511"], "total": [1022]}
    assert sum(op["name"] == "HashJoin" for op in result.profile.operators) == 1


def test_having_removes_groups_before_ranking(session):
    table = pa.table(session.sql("""
        SELECT label, city FROM sales JOIN shops ON shop = id
        GROUP BY id, label, city HAVING sum(amount) < 10
        ORDER BY id DESC LIMIT 2
    """).collect())
    assert table.to_pydict() == {"label": ["4", "3"], "city": ["east", "west"]}


def test_empty_page_keeps_schema(session):
    table = pa.table(session.sql("""
        SELECT label, city FROM sales JOIN shops ON shop = id
        GROUP BY id, label, city ORDER BY id LIMIT 1 OFFSET 512
    """).collect())
    assert table.to_pydict() == {"label": [], "city": []}
    assert table.schema.types == [pa.string(), pa.string()]


def test_repeated_key_parts_and_hidden_order_columns(session):
    ids = list(range(256))
    session.register("bins", pa.table({
        "section": [i // 2 for i in ids], "slot": [i % 2 for i in ids],
        "item": [str(i) for i in ids], "color": ["blue", "red"] * 128,
        "note": pa.array([None] * 256, pa.string()),
    }), primary_key=["section", "slot"])
    session.register("stock", pa.table({
        "s": [i // 2 for i in ids] * 2, "k": [i % 2 for i in ids] * 2, "qty": ids * 2,
    }))
    result = session.sql("""
        SELECT item, color, note FROM stock JOIN bins ON slot = k AND section = s
        GROUP BY slot, section, item, color, note ORDER BY sum(qty) DESC LIMIT 2
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "item": ["255", "254"], "color": ["red", "blue"], "note": [None, None],
    }
    joins = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    assert joins[-1]["build_rows"] == 2


def test_several_groups_for_one_row_in_a_self_join(session):
    ids = list(range(512))
    session.register("staff", pa.table({
        "id": ids, "manager": [i // 4 for i in ids], "shift": [i % 2 for i in ids],
        "name": [str(i) for i in ids], "office": ["HQ"] * len(ids),
    }), primary_key=["id"])
    result = session.sql("""
        SELECT boss.name, boss.office, worker.shift, count(*) AS n
        FROM staff worker JOIN staff boss ON worker.manager = boss.id
        GROUP BY boss.id, boss.name, boss.office, worker.shift
        ORDER BY n DESC, boss.id DESC, worker.shift LIMIT 3
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "name": ["127", "127", "126"], "office": ["HQ", "HQ", "HQ"],
        "shift": [0, 1, 0], "n": [2, 2, 2],
    }
    joins = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    assert joins[-1]["build_rows"] == 3


@pytest.mark.parametrize(("expr", "message"), [
    ("CAST(id AS TINYINT)", "overflow"),
    ("10 // id", "division by zero"),
    ("CAST(code AS INTEGER)", "invalid cast"),
])
def test_checked_projection_runs_before_limit(session, expr, message):
    with pytest.raises(ValueError, match=message):
        session.sql(f"""
            SELECT id, label, city, {expr} AS checked, sum(amount) AS total
            FROM shops JOIN sales ON id = shop
            GROUP BY id, label, city, code ORDER BY total LIMIT 1 OFFSET 1
        """).collect()


def test_duplicate_lookup_and_outer_padding(session):
    session.register("tags", pa.table({"k": [0, 0, 1], "value": ["a", "a", "b"]}))
    session.register("items", pa.table({"ref": [0, 0, 1, None, 4], "price": [3, 5, 2, 7, 6]}))
    table = pa.table(session.sql("""
        SELECT k, value, sum(price) AS total, count(*) AS n
        FROM items LEFT JOIN tags ON ref = k
        GROUP BY k, value ORDER BY k NULLS FIRST LIMIT 3
    """).collect())
    assert table.to_pydict() == {
        "k": [None, 0, 1], "value": [None, "a", "b"],
        "total": [13, 16, 2], "n": [2, 4, 1],
    }


def test_empty_groups(session):
    session.register("empty_sales", pa.table({"k": pa.array([], pa.int64())}))
    q = session.sql("""
        SELECT id, label, city, count(*) AS n FROM empty_sales JOIN shops ON k = id
        GROUP BY id, label, city ORDER BY n LIMIT 1
    """)
    assert pa.table(q.collect()).num_rows == 0


def test_distinct_precedes_limit(session):
    base = """
        SELECT DISTINCT city, code, count(*) AS n FROM shops JOIN sales ON id = shop
        GROUP BY id, city, code ORDER BY n
    """
    table = pa.table(session.sql(base + " LIMIT 3").collect())
    assert table.sort_by([("city", "ascending"), ("code", "ascending")]).to_pydict() == {
        "city": ["east", "east", "west"], "code": ["1", "bad", "1"], "n": [2, 2, 2],
    }
    # Only three distinct rows exist; skipping three must return none even
    # though 512 groups satisfy the late-lookup threshold before deduplication.
    past_end = pa.table(session.sql(base + " LIMIT 3 OFFSET 3").collect())
    assert past_end.num_rows == 0
    assert past_end.schema == table.schema

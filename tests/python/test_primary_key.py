"""A declared primary key: what the SQL planner does with it and how long it lasts."""
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


CUSTOMER = pa.table(
    {"id": [1, 2, 3, 4], "name": ["ann", "bob", "ann", "dee"], "city": ["x", None, "x", None],
     "nation": [10, 20, 10, 30], "score": [0.5, 1.5, 0.5, 2.5],
     "balance": [Decimal("1.50"), Decimal("-2.25"), Decimal("1.50"), Decimal("0.00")]},
    schema=pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string(), nullable=False),
                      pa.field("city", pa.string()), pa.field("nation", pa.int64(), nullable=False),
                      pa.field("score", pa.float64(), nullable=False),
                      pa.field("balance", pa.decimal128(12, 2), nullable=False)]))
ORDERS = pa.table(
    {"oid": [100, 101, 102, 103, 104, 105], "cust": [1, 1, 2, 3, 3, 3], "amount": [1.5, 2.5, 4.0, 8.0, 8.0, 16.0]},
    schema=pa.schema([pa.field("oid", pa.int64(), nullable=False), pa.field("cust", pa.int64(), nullable=False),
                      pa.field("amount", pa.float64(), nullable=False)]))
NATION = pa.table(
    {"nkey": [10, 20, 30], "nname": ["north", "south", "east"]},
    schema=pa.schema([pa.field("nkey", pa.int64(), nullable=False), pa.field("nname", pa.string(), nullable=False)]))
KEYS = {"customer": ["id"], "orders": ["oid"], "nation": ["nkey"]}


@pytest.fixture
def runtime():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime:
        yield runtime


def open_session(runtime, keys):
    session = qe.Session(runtime)
    for name, data in (("customer", CUSTOMER), ("orders", ORDERS), ("nation", NATION)):
        session.register(name, data, primary_key=KEYS[name] if keys else None)
    return session


def group_shape(query):
    """For each GROUP BY of the plan, the keys it compares and the joins it sits below."""
    plan, shapes, at = query.explain(), [], 0
    while (at := plan.find("group [", at)) >= 0:
        keys = plan[at + len("group ["):plan.index("]", at)].partition("; ")[0]
        shapes.append((len(keys.split(", ")), plan.count("(", 0, at) - plan.count(")", 0, at)))
        at += 1
    return shapes


def group_keys(query):
    """How many keys each GROUP BY of the plan compares."""
    return [keys for keys, _ in group_shape(query)]


# Each query lists the number of keys its GROUP BY compares without and with declared keys,
# and then the number of joins the grouping sits below once the keys are declared.
QUERIES = [
    # The key determines its table's other columns, wherever it stands in the list. The orders
    # are grouped by their customer alone, and each group's customer is looked up afterwards.
    ("SELECT id, name, city, sum(amount) AS total FROM customer JOIN orders ON id = cust GROUP BY id, name, city", 3, 1, 1),
    ("SELECT name, id, count(*) AS n FROM customer JOIN orders ON id = cust GROUP BY name, id", 2, 1, 1),
    # An inner join's equality lets the other table's column stand in for the key.
    ("SELECT cust, name, city, sum(amount) AS total FROM customer, orders WHERE id = cust GROUP BY cust, name, city", 3, 1, 1),
    # Through two keys: the customer determines its nation's key, and that key the nation's name.
    ("SELECT id, name, nname, sum(amount) AS total FROM customer, orders, nation "
     "WHERE id = cust AND nation = nkey GROUP BY id, name, nname", 3, 1, 1),
    # A looked-up column can still be filtered, sorted and computed on after the grouping.
    ("SELECT id, upper(name) AS shout, count(*) AS n FROM customer JOIN orders ON id = cust "
     "GROUP BY id, name HAVING name <> 'ann' OR id = 1 ORDER BY name DESC, id", 2, 1, 1),
    ("SELECT id, name, count(DISTINCT amount) AS kinds, count(*) AS n FROM customer JOIN orders ON id = cust "
     "GROUP BY id, name", 2, 1, 1),
    # A filter on the rows that are grouped moves below the lookup with them, and so does a subquery.
    ("SELECT id, name, sum(amount) AS total FROM customer JOIN orders ON id = cust WHERE amount > 2 GROUP BY id, name", 2, 1, 1),
    ("SELECT id, name, sum(amount) AS total FROM (SELECT cust, amount FROM orders WHERE amount < 10) o "
     "JOIN customer ON id = o.cust GROUP BY id, name", 2, 1, 1),
    # The nation repeats once per customer, so the customers are grouped by their nation's key.
    ("SELECT nkey, nname, count(*) AS n FROM customer JOIN nation ON nation = nkey GROUP BY nkey, nname", 2, 1, 1),
    # A decimal that is looked up after the grouping is not a key of it.
    ("SELECT id, balance, name, count(*) AS n FROM customer JOIN orders ON id = cust GROUP BY id, balance, name", 3, 1, 1),

    # The join stays below the grouping when an aggregate reads the looked-up table, when a filter
    # has cut that table down, and when the join compares more than the key. The key still lets
    # the grouping carry the other columns as one value per group.
    ("SELECT id, name, city, max(nation) AS top, sum(amount) AS total FROM customer JOIN orders ON id = cust "
     "GROUP BY id, name, city", 3, 1, 0),
    ("SELECT id, name, sum(amount) AS total FROM customer JOIN orders ON id = cust WHERE nation < 30 GROUP BY id, name", 2, 1, 0),
    ("SELECT id, name, sum(amount) AS total FROM customer JOIN orders ON id = cust AND amount > score GROUP BY id, name", 2, 1, 0),
    ("SELECT id, name, sum(amount) AS total FROM customer JOIN orders ON id = cust WHERE amount > score GROUP BY id, name", 2, 1, 0),
    ("SELECT id, upper(name) AS shout, max(city) AS c FROM customer JOIN orders ON id = cust "
     "GROUP BY id, name HAVING name <> 'ann' OR id = 1 ORDER BY name DESC, id", 2, 1, 0),
    # Integers are carried as strings are, but a float and a decimal stay keys. A float from the
    # looked-up table also keeps the join below: grouping would fold -0.0 into 0.0.
    ("SELECT id, nation, score, name, count(*) AS n FROM customer JOIN orders ON id = cust "
     "GROUP BY id, nation, score, name", 4, 2, 0),
    ("SELECT id, balance, name, max(city) AS c FROM customer JOIN orders ON id = cust GROUP BY id, balance, name", 3, 2, 0),
    # One row per group leaves nothing to save: the table alone, and a join that cannot repeat its rows.
    ("SELECT id, name, count(*) AS n FROM customer GROUP BY id, name", 2, 2, 0),
    ("SELECT id, name, nname, count(*) AS n FROM customer JOIN nation ON nation = nkey GROUP BY id, name, nname", 3, 3, 0),
    ("SELECT oid, name, count(*) AS n FROM orders JOIN customer ON cust = id GROUP BY oid, name", 2, 2, 0),
    # No key is among the columns, so nothing is determined.
    ("SELECT name, city, count(*) AS n FROM customer JOIN orders ON id = cust GROUP BY name, city", 2, 2, 0),
    # An expression is compared as written, even over a determined column.
    ("SELECT id, upper(name) AS shout, count(*) AS n FROM customer JOIN orders ON id = cust GROUP BY id, upper(name)", 2, 2, 0),
    # An outer join's condition does not make its two columns equal on every row.
    ("SELECT cust, name, count(*) AS n FROM customer LEFT JOIN orders ON id = cust GROUP BY cust, name", 2, 2, 0),
]


@pytest.mark.parametrize("sql,plain_keys,declared_keys,joins_above", QUERIES)
def test_declared_key_changes_the_plan_and_not_the_answer(runtime, sql, plain_keys, declared_keys, joins_above):
    with open_session(runtime, False) as plain, open_session(runtime, True) as declared:
        expected = pa.table(plain.sql(sql).collect())
        result = pa.table(declared.sql(sql).collect())
        assert result.schema.equals(expected.schema)
        if " ORDER BY " not in sql:
            order = [(name, "ascending") for name in expected.column_names]
            result, expected = result.sort_by(order), expected.sort_by(order)
        assert result.equals(expected)
        assert expected.num_rows > 1
        assert group_shape(plain.sql(sql))[-1] == (plain_keys, 0)
        assert group_shape(declared.sql(sql))[-1] == (declared_keys, joins_above)


def test_a_group_whose_lookup_finds_nothing_is_dropped(runtime):
    # Order 3 names a customer that is not there and order 4 names none. Grouped first or
    # joined first, neither group reaches the answer, and customer 9 has no orders to show.
    people = pa.table({"id": [1, 2, 9], "name": ["a", "b", "z"]})
    visits = pa.table({"person": pa.array([1, 1, 2, 3, None], pa.int64()), "minutes": [5, 6, 7, 8, 9]})
    sql = "SELECT person, name, sum(minutes) AS total, count(*) AS n FROM visits JOIN people ON person = id GROUP BY person, name"
    with qe.Session(runtime) as session:
        session.register("people", people, primary_key=["id"])
        session.register("visits", visits)
        assert group_shape(session.sql(sql)) == [(1, 1)]
        assert sorted(pa.table(session.sql(sql).collect()).to_pylist(), key=lambda r: r["person"]) == [
            {"person": 1, "name": "a", "total": 11, "n": 2}, {"person": 2, "name": "b", "total": 7, "n": 1}]


def table_reads(query):
    """How many times the query read a registered table."""
    return sum(op["name"] == "TableScan" for op in query.collect(profile=True).profile.to_dict()["operators"])


# A subquery that asks about the other orders of a row's customer, with how many tables are
# read without and with declared keys. With them, a subquery that is answered from the rows the
# outer query already has does not read `orders` again. Of two such subqueries the first is
# answered that way; the second sees the first's result joined on and reads `orders`.
SUBQUERIES = [
    ("SELECT oid FROM orders, customer WHERE id = cust AND nation = 10 "
     "AND amount > (SELECT avg(o2.amount) FROM orders o2 WHERE o2.cust = id)", 3, 2),
    ("SELECT oid FROM orders o JOIN customer ON id = o.cust WHERE nation = 10 "
     "AND amount >= (SELECT max(o2.amount) FROM orders o2 WHERE o2.cust = o.cust)", 3, 2),
    ("SELECT oid, (SELECT sum(o2.amount) FROM orders o2 WHERE id = o2.cust) AS spent, "
     "(SELECT count(*) FROM orders o2 WHERE id = o2.cust) AS n "
     "FROM orders JOIN customer ON id = cust WHERE nation = 10", 4, 3),
    # The first subquery's filter has dropped orders by the time the second is planned.
    ("SELECT oid FROM orders, customer WHERE id = cust AND nation = 10 "
     "AND amount > (SELECT avg(o2.amount) FROM orders o2 WHERE o2.cust = id) "
     "AND oid > (SELECT min(o2.oid) FROM orders o2 WHERE o2.cust = id)", 4, 3),
    # The subquery leaves some of the customer's orders out, or the outer query does.
    ("SELECT oid FROM orders, customer WHERE id = cust AND nation = 10 "
     "AND amount > (SELECT avg(o2.amount) FROM orders o2 WHERE o2.cust = id AND o2.oid <> 105)", 3, 3),
    ("SELECT oid FROM orders, customer WHERE id = cust AND nation = 10 AND oid > 100 "
     "AND amount > (SELECT avg(o2.amount) FROM orders o2 WHERE o2.cust = id)", 3, 3),
    # The subquery's rows are not the rows of one customer.
    ("SELECT oid FROM orders, customer WHERE id = cust AND nation = 10 "
     "AND oid >= (SELECT max(o2.oid) FROM orders o2 WHERE o2.amount = orders.amount)", 3, 3),
    # An outer join keeps customers that have no orders.
    ("SELECT id FROM customer LEFT JOIN orders ON id = cust WHERE nation <> 20 "
     "AND coalesce(amount, 0) >= (SELECT coalesce(max(o2.amount), 0) FROM orders o2 WHERE o2.cust = id)", 3, 3),
]


@pytest.mark.parametrize("sql,plain_reads,declared_reads", SUBQUERIES)
def test_subquery_over_the_outer_rows_does_not_read_the_table_again(runtime, sql, plain_reads, declared_reads):
    with open_session(runtime, False) as plain, open_session(runtime, True) as declared:
        expected = pa.table(plain.sql(sql).collect())
        result = pa.table(declared.sql(sql).collect())
        order = [(name, "ascending") for name in expected.column_names]
        assert result.sort_by(order).equals(expected.sort_by(order))
        assert expected.num_rows > 1
        assert table_reads(plain.sql(sql)) == plain_reads
        assert table_reads(declared.sql(sql)) == declared_reads


def test_subquery_about_other_rows_than_the_outer_ones_reads_the_table(runtime):
    # The outer query has Ann's visits alone. Asked for her own longest visit, the subquery is
    # answered from them. Asked about a room, where Bob stayed longer, about her boss, who is
    # Bob, or about another table with the same columns, it is not: the planner still cuts the
    # subquery down to the keys the outer rows have, with a semi join, and reads the table.
    people = pa.table({"id": [1, 2, 3, 4, 5, 6], "team": ["x", "y", "z", "u", "v", "w"], "boss": [2] * 6})
    visits = pa.table({"person": [1, 1, 2, 3, 4, 5, 6], "room": [7, 8, 7, 9, 10, 11, 12], "minutes": [5, 6, 9, 1, 1, 1, 1]})
    booked = pa.table({"person": [1, 2, 3, 4], "room": [7, 7, 7, 7], "minutes": [5, 1, 1, 1]})
    outer = "SELECT room FROM visits JOIN people ON person = id WHERE team = 'x' AND minutes >= "
    own_longest = outer + "(SELECT max(v2.minutes) FROM visits v2 WHERE v2.person = id)"
    others = [
        (outer + "(SELECT max(v2.minutes) FROM visits v2 WHERE v2.room = visits.room)", [8]),
        (outer + "(SELECT max(v2.minutes) - 4 FROM visits v2 WHERE v2.person = boss)", [7, 8]),
        (outer + "(SELECT max(b.minutes) FROM booked b WHERE b.person = id)", [7, 8]),
    ]
    with qe.Session(runtime) as session:
        session.register("people", people, primary_key=["id"])
        session.register("visits", visits)
        session.register("booked", booked)
        assert pa.table(session.sql(own_longest).collect()).to_pylist() == [{"room": 8}]
        assert "semi join" not in session.sql(own_longest).explain()
        assert table_reads(session.sql(own_longest)) == 2
        for sql, rooms in others:
            assert sorted(r["room"] for r in pa.table(session.sql(sql).collect()).to_pylist()) == rooms
            assert "semi join" in session.sql(sql).explain()


def test_subquery_matched_on_a_null_column_skips_those_rows(runtime):
    # Ann's visit with no room matches no visit, itself included: NULL equals nothing. The
    # subquery must not read it, or `10 % 0` fails the query. Grouping the outer rows by
    # person and room would read it, so the rows are grouped only when the subquery is
    # matched on the join's columns and no others.
    people = pa.table({"id": [1, 2, 3, 4, 5, 6], "team": ["x", "y", "z", "u", "v", "w"]})
    visits = pa.table({"person": [1, 1, 1, 2, 3, 4, 5, 6], "room": [7, 7, None, 7, 9, 10, 11, 12],
                       "minutes": [5, 6, 0, 9, 1, 1, 1, 1]})
    sql = ("SELECT minutes FROM visits JOIN people ON person = id WHERE team = 'x' AND minutes >= "
           "(SELECT max(10 % v2.minutes) FROM visits v2 WHERE v2.person = id AND v2.room = visits.room)")
    with qe.Session(runtime) as session:
        session.register("people", people, primary_key=["id"])
        session.register("visits", visits)
        assert "semi join" in session.sql(sql).explain()
        assert sorted(r["minutes"] for r in pa.table(session.sql(sql).collect()).to_pylist()) == [5, 6]


def test_two_column_key_needs_both_columns(runtime):
    lines = pa.table({"order_id": [1, 1, 2], "line": [1, 2, 1], "note": ["a", "b", "c"]})
    parts = pa.table({"o": [1, 1, 1, 2], "l": [1, 1, 2, 1], "qty": [5, 6, 7, 8]})
    both = "SELECT order_id, line, note, sum(qty) AS q FROM lines JOIN parts ON order_id = o AND line = l GROUP BY order_id, line, note"
    half = "SELECT order_id, note, sum(qty) AS q FROM lines JOIN parts ON order_id = o AND line = l GROUP BY order_id, note"
    with qe.Session(runtime) as session:
        session.register("lines", lines, primary_key=["line", "ORDER_ID"])
        session.register("parts", parts)
        assert group_keys(session.sql(both)) == [2]
        assert group_keys(session.sql(half)) == [2]
        assert sorted(pa.table(session.sql(both).collect()).to_pylist(), key=lambda r: (r["order_id"], r["line"])) == [
            {"order_id": 1, "line": 1, "note": "a", "q": 11}, {"order_id": 1, "line": 2, "note": "b", "q": 7},
            {"order_id": 2, "line": 1, "note": "c", "q": 8}]
        described = pa.table(session.sql("DESCRIBE lines").collect()).to_pylist()
        assert [(r["column_name"], r["key"]) for r in described] == [("order_id", "PRI"), ("line", "PRI"), ("note", "")]


def test_a_carried_column_comes_out_as_the_key_would(runtime):
    # Grouping folds -0.0 into 0.0 and keeps a field's metadata. A carried value would do neither,
    # so such columns stay keys, and only the plain string is carried.
    people = pa.table(
        {"id": [1, 2], "f": pa.array([-0.0, float("nan")], pa.float32()), "tag": ["a", "b"], "name": ["x", "y"]},
        schema=pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("f", pa.float32(), nullable=False),
                          pa.field("tag", pa.string(), nullable=False, metadata={"unit": "label"}),
                          pa.field("name", pa.string(), nullable=False)]))
    visits = pa.table({"person": [1, 1, 2], "minutes": [5, 6, 7]})
    sql = ("SELECT id, f, CAST(f AS VARCHAR) AS shown, tag, name, sum(minutes) AS total "
           "FROM people JOIN visits ON id = person GROUP BY id, f, tag, name ORDER BY id")
    with qe.Session(runtime) as plain, qe.Session(runtime) as declared:
        for session, key in ((plain, None), (declared, ["id"])):
            session.register("people", people, primary_key=key)
            session.register("visits", visits)
        expected = pa.table(plain.sql(sql).collect())
        result = pa.table(declared.sql(sql).collect())
        assert group_keys(plain.sql(sql)) == [4]
        assert group_keys(declared.sql(sql)) == [3]
        assert result.schema.equals(expected.schema, check_metadata=True)
        assert result.schema.field("tag").metadata == {b"unit": b"label"}
        assert list(map(repr, result.to_pylist())) == list(map(repr, expected.to_pylist()))
        assert result.column("shown").to_pylist() == ["0.0", "nan"]
        # Without the float the customer is looked up after the grouping, and its columns come
        # out of the join as they are stored: the tag keeps its metadata.
        looked_up = "SELECT id, tag, name, sum(minutes) AS total FROM people JOIN visits ON id = person GROUP BY id, tag, name"
        expected = pa.table(plain.sql(looked_up).collect())
        result = pa.table(declared.sql(looked_up).collect())
        assert group_shape(declared.sql(looked_up)) == [(1, 1)]
        assert result.schema.equals(expected.schema, check_metadata=True)
        assert sorted(map(repr, result.to_pylist())) == sorted(map(repr, expected.to_pylist()))


def test_equal_floats_do_not_stand_in_for_each_other(runtime):
    # 0.0 equals -0.0, so g does not tell exactly what f holds, and the planner does not follow
    # the join from g to the key f. If it did, name would be carried and one key compared.
    left = pa.table({"f": [0.0, 1.0], "name": ["x", "y"]})
    right = pa.table({"g": [0.0, -0.0, 1.0], "v": [1, 2, 4]})
    sql = "SELECT g, name, sum(v) AS total FROM a JOIN b ON f = g GROUP BY g, name"
    with qe.Session(runtime) as plain, qe.Session(runtime) as declared:
        for session, key in ((plain, None), (declared, ["f"])):
            session.register("a", left, primary_key=key)
            session.register("b", right)
        expected = pa.table(plain.sql(sql).collect())
        result = pa.table(declared.sql(sql).collect())
        assert group_keys(declared.sql(sql)) == [2]
        assert sorted(map(repr, result.to_pylist())) == sorted(map(repr, expected.to_pylist()))
        assert sorted(r["total"] for r in result.to_pylist()) == [3, 4]


def test_columns_of_two_types_do_not_stand_in_for_each_other(runtime):
    # The join converts one side to compare them, and a conversion can map several values to one.
    people = pa.table({"k": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})
    visits = pa.table({"person": pa.array([1, 1, 2], pa.int32()), "minutes": [5, 6, 7]})
    sql = "SELECT person, name, sum(minutes) AS total FROM people JOIN visits ON k = person GROUP BY person, name"
    with qe.Session(runtime) as session:
        session.register("people", people, primary_key=["k"])
        session.register("visits", visits)
        assert group_keys(session.sql(sql)) == [2]
        assert sorted(pa.table(session.sql(sql).collect()).to_pylist(), key=lambda r: r["person"]) == [
            {"person": 1, "name": "a", "total": 11}, {"person": 2, "name": "b", "total": 7}]
        # The key itself still determines its own table's columns.
        own = "SELECT k, name, sum(minutes) AS total FROM people JOIN visits ON k = person GROUP BY k, name"
        assert group_keys(session.sql(own)) == [1]


def keyed(session, name):
    described = pa.table(session.sql(f"DESCRIBE {name}").collect()).to_pylist()
    return [r["column_name"] for r in described if r["key"] == "PRI"]


def test_declared_key_lasts_until_the_table_changes(runtime, tmp_path):
    with qe.Session(runtime) as session:
        session.register("customer", CUSTOMER, primary_key=["ID"])
        assert keyed(session, "customer") == ["id"]
        # A view over the table is not a table with that key.
        session.execute("CREATE VIEW v AS SELECT * FROM customer")
        assert keyed(session, "v") == []

        session.register("orders", ORDERS)
        sql = "SELECT id, name, count(*) AS n FROM {} JOIN orders ON id = cust GROUP BY id, name"
        assert group_keys(session.sql(sql.format("customer"))) == [1]

        # Nothing checks new rows against the key, so writing to the table drops it.
        session.execute("INSERT INTO customer VALUES (1, 'twin', NULL, 10, 0.0, 0.00)")
        assert keyed(session, "customer") == []
        assert group_keys(session.sql(sql.format("customer"))) == [2]
        assert sorted(pa.table(session.sql(sql.format("customer")).collect()).to_pylist(), key=repr) == [
            {"id": 1, "name": "ann", "n": 2}, {"id": 1, "name": "twin", "n": 2},
            {"id": 2, "name": "bob", "n": 1}, {"id": 3, "name": "ann", "n": 3}]

        session.register("customer", CUSTOMER, primary_key=["id"])
        assert keyed(session, "customer") == ["id"]
        session.execute("DELETE FROM customer WHERE id = 4")
        assert keyed(session, "customer") == []

        session.register("customer", CUSTOMER, primary_key=["id"])
        session.register("customer", CUSTOMER)
        assert keyed(session, "customer") == []

        # A registered query and a registered file take a key as a table does.
        path = tmp_path / "customer.parquet"
        import pyarrow.parquet as pq
        pq.write_table(CUSTOMER, path)
        session.register("scanned", session.scan_parquet(path), primary_key=["id"])
        session.register("filed", str(path), primary_key=["id"])
        for name in ("scanned", "filed"):
            assert keyed(session, name) == ["id"]
            assert group_keys(session.sql(sql.format(name))) == [1]


def test_a_key_of_a_file_that_is_written_again(runtime, tmp_path):
    import pyarrow.parquet as pq
    path = tmp_path / "customer.parquet"
    rows = {"id": [1, 2, 3], "city": [10, 10, 20], "since": [5, 5, 6]}
    with qe.Session(runtime) as session:
        session.register("orders", pa.table({"customer": [1, 1, 2, 2, 3]}))
        pq.write_table(pa.table(rows), path)
        session.register("customer", str(path), primary_key=["id"])
        sql = "SELECT c.city, c.id, count(*) AS n FROM orders JOIN customer AS c ON orders.customer = c.id GROUP BY c.city, c.id ORDER BY 1, 2"
        expected = {"city": [10, 10, 20], "id": [1, 2, 3], "n": [2, 2, 1]}
        # The key goes with the name of its column, wherever the file has it now.
        for names in (["id", "city", "since"], ["city", "id", "since"], ["since", "city", "id"], ["city", "id"]):
            pq.write_table(pa.table({name: rows[name] for name in names}), path)
            assert pa.table(session.sql(sql).collect()).to_pydict() == expected
        # Its type does not matter, nor the case of its name.
        pq.write_table(pa.table({"city": rows["city"], "ID": pa.array(rows["id"], pa.float64())}), path)
        assert pa.table(session.sql(sql).collect()).to_pydict() == {"city": [10, 10, 20], "ID": [1, 2, 3], "n": [2, 2, 1]}
        # A type that cannot be read only matters to a query that needs the column.
        pq.write_table(pa.table({"city": rows["city"], "id": pa.array(rows["id"], pa.decimal256(50, 0))}), path)
        assert pa.table(session.sql("SELECT city, count(*) AS n FROM customer GROUP BY city ORDER BY 1").collect()).to_pydict() == {"city": [10, 20], "n": [2, 1]}
        with pytest.raises(NotImplementedError, match="'id'"):
            session.sql("SELECT id FROM customer")
        # Without the column, the key means nothing. That is an error, as when it is declared.
        pq.write_table(pa.table({"city": rows["city"], "item": rows["id"], "since": rows["since"]}), path)
        with pytest.raises(ValueError, match="primary key column not found in customer: id. The file has changed .* register it again"):
            session.sql("SELECT count(*) FROM customer")
        session.register("customer", str(path), primary_key=["item"])
        assert pa.table(session.sql(sql.replace("c.id", "c.item")).collect()).to_pydict() == {"city": [10, 10, 20], "item": [1, 2, 3], "n": [2, 2, 1]}


@pytest.mark.parametrize("key,message", [
    (["missing"], "primary key column not found"), (["id", "ID"], "listed twice"), ([], "at least one column"),
    # Two columns differ only by case, and SQL could not tell which one a query means either.
    (["city"], "ambiguous")])
@pytest.mark.parametrize("source", ["table", "batch", "result", "query", "file", "files"])
def test_rejected_key_changes_nothing(runtime, tmp_path, source, key, message):
    data = CUSTOMER.append_column("CITY", CUSTOMER.column("id"))
    with qe.Session(runtime) as session:
        session.from_arrow(data).write_parquet(tmp_path / "data.parquet")
        sources = {"table": data, "batch": data.to_batches()[0], "result": session.from_arrow(data).collect(), "query": session.from_arrow(data.to_batches()[0]),
                   "file": tmp_path / "data.parquet", "files": [tmp_path / "data.parquet"] * 2}
        before = CUSTOMER.slice(0, 1)
        session.register("customer", before, primary_key=["id"])
        with pytest.raises(ValueError, match=message):
            session.register("customer", sources[source], primary_key=key)
        assert pa.table(session.sql("FROM customer").collect()).equals(before)
        assert keyed(session, "customer") == ["id"]
        # A name that was free stays free.
        for wrong, error in ((key, ValueError), (7, TypeError)):
            with pytest.raises(error):
                session.register("other", sources[source], primary_key=wrong)
        assert session.tables() == ["customer"]
        # The right key declares it for the new rows, and no key drops it.
        session.register("customer", sources[source], primary_key="ID" if source == "batch" else ["id"])
        assert keyed(session, "customer") == ["id"]
        assert session.sql("FROM customer").collect().num_rows == (8 if source == "files" else 4)
        session.register("customer", sources[source])
        assert keyed(session, "customer") == []


@pytest.mark.parametrize("native", [False, True], ids=["reader", "native"])
@pytest.mark.parametrize("key, message", [("id", "not found in orders: id"), (["oid", "OID"], "listed twice"), ("total", "ambiguous")])
def test_rejected_key_leaves_a_stream_unread(runtime, native, key, message):
    # A stream can be read only once, so the key is checked before that.
    data = ORDERS.append_column("total", ORDERS.column("oid")).append_column("TOTAL", ORDERS.column("oid"))
    batches = data.to_batches(max_chunksize=2)
    with qe.Session(runtime) as session, make_runtime() as other, qe.Session(other) as producer:
        def stream():
            reader = pa.RecordBatchReader.from_batches(data.schema, batches)
            return producer.from_arrow(reader).stream() if native else reader

        with stream() as first, stream() as second:
            for source in (first, second):
                with pytest.raises(ValueError, match=message):
                    session.register("orders", source, primary_key=key)
            assert session.tables() == []
            assert pa.Table.from_batches([pa.record_batch(batch) for batch in first]).equals(data)
            session.register("orders", second, primary_key="oid")
        assert keyed(session, "orders") == ["oid"]
        # SQL tells TOTAL from total by another name.
        assert pa.table(session.sql("FROM orders").collect()).rename_columns(data.column_names).equals(data)


def test_alter_table_declares_a_key(runtime):
    sql = "SELECT id, name, count(*) AS n FROM customer JOIN orders ON id = cust GROUP BY id, name"
    with qe.Session(runtime) as session:
        session.register("customer", CUSTOMER)
        session.register("orders", ORDERS)
        assert session.execute("ALTER TABLE customer ADD PRIMARY KEY (ID) NOT ENFORCED").table is None
        assert keyed(session, "customer") == ["id"]
        assert group_keys(session.sql(sql)) == [1]
        # A temporary table of the same name is the one a bare name means.
        session.execute("CREATE TEMP TABLE customer AS SELECT id, name FROM main.customer WHERE id < 3")
        assert keyed(session, "customer") == []
        session.execute("ALTER TABLE customer ADD PRIMARY KEY (name, id) NOT ENFORCED")
        assert keyed(session, "customer") == ["id", "name"]
        session.execute("DROP TABLE temp.customer")
        assert keyed(session, "customer") == ["id"]
        session.execute("ALTER TABLE main.orders ADD PRIMARY KEY (oid) NOT ENFORCED")
        assert keyed(session, "orders") == ["oid"]

        session.execute("CREATE VIEW names AS SELECT id, name FROM customer")
        for statement, error, message in [
            ("ALTER TABLE customer ADD PRIMARY KEY (id)", NotImplementedError, "NOT ENFORCED"),
            ("ALTER TABLE customer ADD COLUMN extra BIGINT", NotImplementedError, "ADD PRIMARY KEY"),
            ("ALTER TABLE customer ADD PRIMARY KEY (missing) NOT ENFORCED", ValueError, "column not found"),
            ("ALTER TABLE customer ADD PRIMARY KEY (id, id) NOT ENFORCED", ValueError, "listed twice"),
            ("ALTER TABLE absent ADD PRIMARY KEY (id) NOT ENFORCED", ValueError, "does not exist"),
            ("ALTER TABLE temp.orders ADD PRIMARY KEY (oid) NOT ENFORCED", ValueError, "does not exist"),
            ("ALTER TABLE other.orders ADD PRIMARY KEY (oid) NOT ENFORCED", ValueError, "unknown schema"),
            ("ALTER TABLE names ADD PRIMARY KEY (id) NOT ENFORCED", ValueError, "view"),
        ]:
            with pytest.raises(error, match=message):
                session.execute(statement)
        assert keyed(session, "customer") == ["id"]

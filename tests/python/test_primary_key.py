"""A declared primary key: what the SQL planner does with it, and register(). The answers of the queries are in tests/sql_templates/primary_keys.py."""
from decimal import Decimal
import importlib.util
from pathlib import Path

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


def template():
    path = Path(__file__).parents[1] / "sql_templates/primary_keys.py"
    spec = importlib.util.spec_from_file_location("primary_key_queries", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def table_reads(query):
    """How many times the query read a registered table."""
    return sum(op["name"] == "TableScan" for op in query.collect(profile=True).profile.to_dict()["operators"])


def test_plans_with_and_without_a_key(runtime):
    queries = template()
    with open_session(runtime, False) as plain, open_session(runtime, True) as declared:
        for sql, plain_keys, declared_keys, joins_above in queries.QUERIES:
            assert group_shape(plain.sql(sql))[-1] == (plain_keys, 0), sql
            assert group_shape(declared.sql(sql))[-1] == (declared_keys, joins_above), sql
        for sql, plain_reads, declared_reads in queries.SUBQUERIES:
            assert table_reads(plain.sql(sql)) == plain_reads, sql
            assert table_reads(declared.sql(sql)) == declared_reads, sql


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


def test_what_does_not_stand_in_for_a_key(runtime):
    # One of two columns, a float that is equal, and a column of another type.
    tables = {"lines": ({"order_id": [1, 1, 2], "line": [1, 2, 1], "note": ["a", "b", "c"]}, ["line", "ORDER_ID"]), "parts": ({"o": [1, 1, 1, 2], "l": [1, 1, 2, 1], "qty": [5, 6, 7, 8]}, None),
              "a": ({"f": [0.0, 1.0], "name": ["x", "y"]}, ["f"]), "b": ({"g": [0.0, -0.0, 1.0], "v": [1, 2, 4]}, None),
              "people": ({"k": [1, 2], "name": ["a", "b"]}, ["k"]), "visits": ({"person": pa.array([1, 1, 2], pa.int32()), "minutes": [5, 6, 7]}, None)}
    with qe.Session(runtime) as session:
        for name, (columns, key) in tables.items():
            session.register(name, pa.table(columns), primary_key=key)
        for sql, keys in [("SELECT order_id, line, note, sum(qty) FROM lines JOIN parts ON order_id = o AND line = l GROUP BY order_id, line, note", 2),
                          ("SELECT order_id, note, sum(qty) FROM lines JOIN parts ON order_id = o AND line = l GROUP BY order_id, note", 2),
                          ("SELECT g, name, sum(v) FROM a JOIN b ON f = g GROUP BY g, name", 2), ("SELECT person, name, sum(minutes) FROM people JOIN visits ON k = person GROUP BY person, name", 2),
                          # The key itself still determines its own table's columns.
                          ("SELECT k, name, sum(minutes) FROM people JOIN visits ON k = person GROUP BY k, name", 1)]:
            assert group_keys(session.sql(sql)) == [keys], sql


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


@pytest.mark.parametrize("source", ["table", "batch", "result", "query", "file", "files"])
def test_rejected_key_changes_nothing(runtime, tmp_path, source):
    data = CUSTOMER.append_column("CITY", CUSTOMER.column("id"))
    with qe.Session(runtime) as session:
        session.from_arrow(data).write_parquet(tmp_path / "data.parquet")
        sources = {"table": data, "batch": data.to_batches()[0], "result": session.from_arrow(data).collect(), "query": session.from_arrow(data.to_batches()[0]),
                   "file": tmp_path / "data.parquet", "files": [tmp_path / "data.parquet"] * 2}
        before = CUSTOMER.slice(0, 1)
        session.register("customer", before, primary_key=["id"])
        # Two columns differ only by case, and SQL could not tell which one a query means either.
        for wrong, error, message in [(["missing"], ValueError, "primary key column not found"), (["id", "ID"], ValueError, "listed twice"), ([], ValueError, "at least one column"),
                                      (["city"], ValueError, "ambiguous"), (7, TypeError, None)]:
            # A name that was free stays free.
            for name in ("customer", "other"):
                with pytest.raises(error, match=message):
                    session.register(name, sources[source], primary_key=wrong)
        assert pa.table(session.sql("FROM customer").collect()).equals(before)
        assert keyed(session, "customer") == ["id"] and session.tables() == ["customer"]
        # The right key declares it for the new rows, and no key drops it.
        session.register("customer", sources[source], primary_key="ID" if source == "batch" else ["id"])
        assert keyed(session, "customer") == ["id"]
        assert session.sql("FROM customer").collect().num_rows == (8 if source == "files" else 4)
        session.register("customer", sources[source])
        assert keyed(session, "customer") == []


@pytest.mark.parametrize("native", [False, True], ids=["reader", "native"])
def test_rejected_key_leaves_a_stream_unread(runtime, native):
    # A stream can be read only once, so the key is checked before that.
    data = ORDERS.append_column("total", ORDERS.column("oid")).append_column("TOTAL", ORDERS.column("oid"))
    batches = data.to_batches(max_chunksize=2)
    with qe.Session(runtime) as session, make_runtime() as other, qe.Session(other) as producer:
        def stream():
            reader = pa.RecordBatchReader.from_batches(data.schema, batches)
            return producer.from_arrow(reader).stream() if native else reader

        with stream() as first, stream() as second:
            for key, message in [("id", "not found in orders: id"), (["oid", "OID"], "listed twice"), ("total", "ambiguous")]:
                for source in (first, second):
                    with pytest.raises(ValueError, match=message):
                        session.register("orders", source, primary_key=key)
            assert session.tables() == []
            assert pa.Table.from_batches([pa.record_batch(batch) for batch in first]).equals(data)
            session.register("orders", second, primary_key="oid")
        assert keyed(session, "orders") == ["oid"]
        # SQL tells TOTAL from total by another name.
        assert pa.table(session.sql("FROM orders").collect()).rename_columns(data.column_names).equals(data)

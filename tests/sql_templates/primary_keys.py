"""A declared primary key changes the plan of a query and not its answer. tests/python/test_primary_key.py looks at the plans of the same queries."""
import functools

TABLES = {
    "customer": ({"id": "BIGINT NOT NULL", "name": "VARCHAR NOT NULL", "city": "VARCHAR", "nation": "BIGINT NOT NULL", "score": "DOUBLE NOT NULL", "balance": "DECIMAL(12, 2) NOT NULL"},
                 [(1, "ann", "x", 10, 0.5, "1.50"), (2, "bob", None, 20, 1.5, "-2.25"), (3, "ann", "x", 10, 0.5, "1.50"), (4, "dee", None, 30, 2.5, "0.00")], "id"),
    "orders": ({"oid": "BIGINT NOT NULL", "cust": "BIGINT NOT NULL", "amount": "DOUBLE NOT NULL"}, [(100, 1, 1.5), (101, 1, 2.5), (102, 2, 4.0), (103, 3, 8.0), (104, 3, 8.0), (105, 3, 16.0)], "oid"),
    "nation": ({"nkey": "BIGINT NOT NULL", "nname": "VARCHAR NOT NULL"}, [(10, "north"), (20, "south"), (30, "east")], "nkey")}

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
    # A product can become too large, but nothing else in it can fail.
    ("SELECT id, name, sum(oid * cust) AS total, sum(oid::DECIMAL(38, 0) * 0.1 * 0.1) AS part FROM customer JOIN orders ON id = cust GROUP BY id, name", 2, 1, 1),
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
    # A value that can fail must not be computed for an order without a customer.
    ("SELECT id, name, sum(1000 // cust) AS total FROM customer JOIN orders ON id = cust GROUP BY id, name", 2, 1, 0),
    ("SELECT id, name, count(DISTINCT CAST(CAST(oid AS VARCHAR) AS INTEGER)) AS kinds FROM customer JOIN orders ON id = cust GROUP BY id, name", 2, 1, 0),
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

PEOPLE, VISITS = {"id": "BIGINT", "name": "VARCHAR"}, {"person": "BIGINT", "minutes": "BIGINT"}
OUTER = "SELECT room FROM visits JOIN people ON person = id WHERE team = 'x' AND minutes >= "
# Tables, each with its key, and queries.
STORIES = {
    # Order 3 names a customer that is not there and order 4 names none. Grouped first or joined first, neither group
    # reaches the answer, and customer 9 has no orders to show.
    "dropped_groups": ({"people": (PEOPLE, [(1, "a"), (2, "b"), (9, "z")], "id"), "visits": (VISITS, [(1, 5), (1, 6), (2, 7), (3, 8), (None, 9)], None)}, [
        "SELECT person, name, sum(minutes) AS total, count(*) AS n FROM visits JOIN people ON person = id GROUP BY person, name"]),
    # The outer query has Ann's visits alone. Asked for her own longest visit, the subquery is answered from them. Asked about a
    # room, where Bob stayed longer, about her boss, who is Bob, or about another table with the same columns, it is not.
    "other_rows": ({"people": ({"id": "BIGINT", "team": "VARCHAR", "boss": "BIGINT"}, [(k + 1, team, 2) for k, team in enumerate("xyzuvw")], "id"),
                    "visits": ({"person": "BIGINT", "room": "BIGINT", "minutes": "BIGINT"}, [(1, 7, 5), (1, 8, 6), (2, 7, 9), (3, 9, 1), (4, 10, 1), (5, 11, 1), (6, 12, 1)], None),
                    "booked": ({"person": "BIGINT", "room": "BIGINT", "minutes": "BIGINT"}, [(1, 7, 5), (2, 7, 1), (3, 7, 1), (4, 7, 1)], None)}, [
        OUTER + "(SELECT max(v2.minutes) FROM visits v2 WHERE v2.person = id)", OUTER + "(SELECT max(v2.minutes) FROM visits v2 WHERE v2.room = visits.room)",
        OUTER + "(SELECT max(v2.minutes) - 4 FROM visits v2 WHERE v2.person = boss)", OUTER + "(SELECT max(b.minutes) FROM booked b WHERE b.person = id)"]),
    # Ann's visit with no room matches no visit, itself included: NULL equals nothing.
    "null_columns": ({"people": ({"id": "BIGINT", "team": "VARCHAR"}, [(k + 1, team) for k, team in enumerate("xyzuvw")], "id"),
                      "visits": ({"person": "BIGINT", "room": "BIGINT", "minutes": "BIGINT"}, [(1, 7, 5), (1, 7, 6), (1, None, 0), (2, 7, 9), (3, 9, 1), (4, 10, 1), (5, 11, 1), (6, 12, 1)], None)}, [
        "SELECT minutes FROM visits JOIN people ON person = id WHERE team = 'x' AND minutes >= (SELECT max(10 % v2.minutes) FROM visits v2 WHERE v2.person = id AND v2.room = visits.room)"]),
    "two_columns": ({"lines": ({"order_id": "BIGINT", "line": "BIGINT", "note": "VARCHAR"}, [(1, 1, "a"), (1, 2, "b"), (2, 1, "c")], "line, ORDER_ID"),
                     "parts": ({"o": "BIGINT", "l": "BIGINT", "qty": "BIGINT"}, [(1, 1, 5), (1, 1, 6), (1, 2, 7), (2, 1, 8)], None)}, [
        f"SELECT {columns}, sum(qty) AS q FROM lines JOIN parts ON order_id = o AND line = l GROUP BY {columns}" for columns in ("order_id, line, note", "order_id, note", "line, note")] + [
        # One of the two columns alone says nothing about the note.
        "SELECT order_id, note, sum(qty) AS q FROM lines JOIN parts ON order_id = o GROUP BY order_id, note", "SELECT line, note, sum(qty) AS q FROM lines JOIN parts ON line = l GROUP BY line, note",
        "SELECT line, note, count(*) AS q FROM lines, parts GROUP BY line, note"]),
    # 0.0 equals -0.0, so g does not tell exactly what f holds.
    "floats": ({"a": ({"f": "DOUBLE", "name": "VARCHAR"}, [(0.0, "x"), (1.0, "y")], "f"), "b": ({"g": "DOUBLE", "v": "BIGINT"}, [(0.0, 1), ("-0.0", 2), (1.0, 4)], None)}, [
        "SELECT g, name, sum(v) AS total FROM a JOIN b ON f = g GROUP BY g, name"]),
    # The join converts one side to compare them, and a conversion can map several values to one.
    "two_types": ({"people": ({"k": "BIGINT", "name": "VARCHAR"}, [(1, "a"), (2, "b")], "k"), "visits": ({"person": "INTEGER", "minutes": "BIGINT"}, [(1, 5), (1, 6), (2, 7)], None)}, [
        f"SELECT {key}, name, sum(minutes) AS total FROM people JOIN visits ON k = person GROUP BY {key}, name" for key in ("person", "k")])}


def with_and_without(tables, queries, file):
    for name, (columns, rows, _) in tables.items():
        file.table(name, columns, rows)
    for query in queries:
        file.query(query)
    for name, (_, _, key) in tables.items():
        if key:
            file.statement(f"ALTER TABLE {name} ADD PRIMARY KEY ({key}) NOT ENFORCED", duckdb=False)
    for query in queries:
        file.query(query)


def carried(file):
    """Grouping folds -0.0 into 0.0, which a value that is carried along with the key would not do."""
    file.table("people", {"id": "BIGINT NOT NULL", "f": "FLOAT NOT NULL", "name": "VARCHAR NOT NULL"}, [(1, "-0.0", "x"), (2, "nan", "y")])
    file.table("visits", VISITS, [(1, 5), (1, 6), (2, 7)])
    for _ in range(2):
        file.query("SELECT id, f, CAST(f AS VARCHAR) AS shown, name, sum(minutes) AS total FROM people JOIN visits ON id = person GROUP BY id, f, name ORDER BY id",
                   ["id int64", "f float32", "shown utf8", "name utf8", "total int64"], [(1, 0.0, "0.0", "x", 11), (2, float("nan"), "nan", "y", 7)])
        file.statement("ALTER TABLE people ADD PRIMARY KEY (id) NOT ENFORCED", duckdb=False)


def declared(file):
    """How a key is declared, and that it lasts until the table changes."""
    def keys(table, *names, columns=("id", "name")):
        file.query(f"DESCRIBE {table}", ["column_name utf8", "column_type utf8", "null utf8", "key utf8"],
                   [(name, "utf8" if name == "name" else "int64", "YES", "PRI" if name in names else "") for name in columns], nosort=True)

    def declare(table, columns):
        file.statement(f"ALTER TABLE {table} ADD PRIMARY KEY ({columns}) NOT ENFORCED", duckdb=False)

    file.table("customer", PEOPLE, [(1, "a"), (2, "b"), (3, "c")])
    file.table("orders", {"oid": "BIGINT"}, [(1,)])
    keys("customer")
    declare("customer", "ID")
    keys("customer", "id")
    # A temporary table of the same name is the one a bare name means.
    file.statement("CREATE TEMP TABLE customer AS SELECT id, name FROM main.customer WHERE id < 3", duckdb=False)
    keys("customer")
    declare("customer", "name, id")
    keys("customer", "id", "name")
    file.statement("DROP TABLE temp.customer", duckdb=False)
    keys("customer", "id")
    declare("main.orders", "oid")
    keys("orders", "oid", columns=["oid"])
    # A view over the table is not a table with that key.
    file.statement("CREATE VIEW names AS SELECT id, name FROM customer")
    keys("names")
    file.refused("NotImplemented", "a primary key is not checked; write NOT ENFORCED", "ALTER TABLE customer ADD PRIMARY KEY (id)")
    file.refused("NotImplemented", "ALTER TABLE only supports ADD PRIMARY KEY (columns) NOT ENFORCED", "ALTER TABLE customer ADD COLUMN extra BIGINT")
    for table, columns, message in [("customer", "missing", "primary key column not found in customer: missing"), ("customer", "id, id", "primary key column listed twice: id"),
                                    ("absent", "id", "table does not exist: absent"), ("temp.orders", "oid", "table does not exist: orders"), ("other.orders", "oid", "unknown schema: other"),
                                    ("names", "id", "a view cannot have a declared primary key: names")]:
        file.refused("Invalid", message, f"ALTER TABLE {table} ADD PRIMARY KEY ({columns}) NOT ENFORCED")
    keys("customer", "id")
    # Nothing checks new rows against the key, so a change drops it.
    for change in ("INSERT INTO customer VALUES (1, 'twin')", "DELETE FROM customer WHERE id = 3", "UPDATE customer SET id = 7 WHERE id = 2",
                   "MERGE INTO customer USING (SELECT 7 AS k) s ON id = k WHEN MATCHED THEN DELETE", "CREATE OR REPLACE TABLE customer AS SELECT 5::BIGINT AS id, 'e' AS name"):
        file.statement(change)
        keys("customer")
        declare("customer", "id")
        keys("customer", "id")


FILES = {"queries": functools.partial(with_and_without, TABLES, [sql for sql, *_ in QUERIES + SUBQUERIES])} | {
    name: functools.partial(with_and_without, *story) for name, story in STORIES.items()} | {"carried": carried, "declared": declared}

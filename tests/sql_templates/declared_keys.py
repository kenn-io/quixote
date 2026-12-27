"""Subqueries and groupings over tables with declared keys. A key lets the planner use a grouping of a subquery for the query around it, group
before a join, or read a table once for both. The rows have to stay those of the statement."""

SHOPS = {
    "shops": ({"id": "BIGINT", "label": "VARCHAR"}, [(1, "a"), (2, "a"), (3, "b"), (4, "c")]),
    "sales": ({"shop": "BIGINT", "units": "SMALLINT", "cost": "BIGINT"}, [(1, 5, 1), (1, 5, 2), (1, None, 3), (2, 7, 4), (2, 8, 5), (3, None, 6), (5, 25, 7), (None, 40, 8)]),
    # No region has the code b, so shop 3 is dropped.
    "regions": ({"code": "VARCHAR", "area": "BIGINT"}, [("a", 1), ("c", 9)]),
    "tags": ({"ref": "BIGINT"}, [(1,), (1,), (2,), (4,)]),
    "returns": ({"shop": "BIGINT", "units": "SMALLINT"}, [(1, 4), (1, 5), (2, 2)]),
    "branches": ({"id": "BIGINT", "parent": "BIGINT"}, [(1, 4), (2, 1), (3, 2), (4, 3)])}
MANY = "(SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10)"
VALUES = ["sum(units)", "sum(DISTINCT units)", "sum(units) FILTER (WHERE cost > 1)", "count(*)", "count(units)", "avg(units)", "min(cost)", "max(cost)", "sum(cost)"]
CONDITIONS = [
    f"id IN {MANY}", f"id NOT IN {MANY}",
    "id IN (SELECT shop FROM sales WHERE cost > 1 GROUP BY shop HAVING sum(units) > 6)",
    "id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) > 6) AND cost > 1",
    "id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(cost) > 4)",
    "id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) > 6 LIMIT 0)",
    "id IN (SELECT shop + 1 FROM sales GROUP BY shop HAVING sum(units) > 6)",
    "EXISTS (SELECT 1 FROM sales h WHERE h.shop = id AND h.cost > sales.cost)",
    "id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10 AND count(units) > 0)",
    "id <> 3 AND id IN (SELECT shop FROM sales GROUP BY shop HAVING max(cost) >= 3 AND min(cost) > 0)",
    "id IN (SELECT k FROM sales AS history(k, x, y) GROUP BY k HAVING (sum(x) >= 10 OR count(x) = 0) AND count(*) > 0)",
    # The same columns of another table are not the same rows.
    "id IN (SELECT shop FROM returns GROUP BY shop HAVING sum(units) > 5)"]
OTHER_TABLES = [
    *(f"SELECT id, area, {value} AS total FROM shops JOIN regions ON label = code JOIN sales ON id = shop WHERE {condition} AND id IN {MANY} GROUP BY id, area"
      for value, condition in (("sum(units)", "area = 1"), ("sum(units)", "area = 9"), ("sum(units)", "cost > 1"), ("sum(units + area)", "true"), ("sum(area)", "true"))),
    *(f"SELECT ref, sum(units) AS total FROM tags {kind} JOIN sales ON ref = shop WHERE ref IN {MANY} GROUP BY ref" for kind in ("LEFT", "INNER")),
    # A key more than the subquery has, and a subquery for another column.
    f"SELECT id, cost, sum(units) AS total FROM shops JOIN sales ON id = shop WHERE id IN {MANY} GROUP BY id, cost",
    f"SELECT id, sum(units) AS total FROM branches JOIN sales ON id = shop WHERE parent IN {MANY} GROUP BY id"]

STORES = {
    "stores": ({"id": "BIGINT", "area": "BIGINT"}, [(1, 1), (2, 1), (3, 2), (4, None)]),
    "sales": ({"store": "BIGINT", "units": "BIGINT"}, [(1, 5), (1, 5), (1, None), (2, 7), (3, None), (3, None), (7, 8), (None, 9)]),
    "offers": ({"owner": "BIGINT", "qty": "BIGINT"}, [(1, 2), (1, None), (2, 7), (3, None), (4, 0), (None, 1)]),
    "tags": ({"id": "BIGINT"}, [(1,), (1,), (4,), (4,)]),
    "bins": ({"site": "BIGINT", "slot": "BIGINT"}, [(1, 1), (1, 2), (2, 1)]),
    "parts": ({"s": "BIGINT", "k": "BIGINT", "ok": "BOOLEAN"}, [(1, 1, True), (1, 1, True), (1, 1, True), (1, 2, False), (1, 2, True), (2, 1, None), (2, None, True)])}
COUNTED = "(SELECT id, count(units) AS n FROM stores LEFT JOIN sales ON id = store GROUP BY id) t"
KEPT_SIDE = [
    *(f"SELECT id, area, count(*) AS n, count(units) AS present, min(units) AS lo, max(units) AS hi FROM {tables} ON id = store GROUP BY id, area"
      for tables in ("stores LEFT JOIN sales", "sales RIGHT JOIN stores")),
    "SELECT id, count(store) AS n FROM stores LEFT JOIN sales ON area = store GROUP BY id HAVING count(store) <> 1",
    "SELECT site, slot, count(s) AS n FROM bins LEFT JOIN parts ON site = s AND slot = k AND ok GROUP BY site, slot",
    # Store 3 has a single NULL offer. IN and NOT IN are both unknown.
    f"SELECT id FROM {COUNTED} WHERE EXISTS (SELECT 1 FROM offers WHERE owner = t.id AND qty <> t.n)",
    f"SELECT id FROM {COUNTED} WHERE NOT EXISTS (SELECT 1 FROM offers WHERE owner = t.id AND qty <> t.n)",
    f"SELECT id FROM {COUNTED} WHERE n IN (SELECT qty FROM offers WHERE owner = t.id)",
    f"SELECT id FROM {COUNTED} WHERE n NOT IN (SELECT qty FROM offers WHERE owner = t.id)",
    # Without a key, a row can be there twice.
    "SELECT id, count(store) AS matches, count(*) AS n FROM tags LEFT JOIN sales ON id = store GROUP BY id",
    "SELECT area, count(store) AS n FROM stores LEFT JOIN sales ON id = store GROUP BY area",
    "SELECT id, count(*) AS n FROM stores LEFT JOIN sales ON id = store AND area < units GROUP BY id",
    "SELECT id, count(*) AS n FROM stores LEFT JOIN sales ON id = store WHERE units IS NULL GROUP BY id",
    "SELECT id, count(area) AS n FROM stores LEFT JOIN sales ON id = store GROUP BY id",
    "SELECT id, units, count(*) AS n FROM stores LEFT JOIN sales ON id = store GROUP BY id, units",
    "SELECT id, count(k) AS a, count(*) AS b FROM stores LEFT JOIN empty ON id = k GROUP BY id",
    "SELECT k, count(store) AS n FROM empty LEFT JOIN sales ON k = store GROUP BY k"]

OFFERS = {
    "shops": ({"id": "BIGINT", "area": "VARCHAR"}, [(i + 1, "abcdefgh"[i]) for i in range(8)]),
    "vendors": ({"id": "BIGINT", "active": "BOOLEAN"}, [(10, True), (20, False), (30, True)]),
    "offers": ({"shop": "BIGINT", "vendor": "BIGINT", "alt": "BIGINT", "price": "BIGINT"},
               [(1, 10, 20, 5), (1, 10, 20, 5), (1, 30, 10, None), (1, 20, 30, 2), (1, None, 10, 1), (2, 10, 10, 4), (3, 30, 30, 3), *((i, 10, 10, i) for i in range(4, 9)), (None, 10, 10, 0)]),
    "bins": ({"shop": "BIGINT", "vendor": "BIGINT"}, [(1, 10), (1, 30), (2, 10), (3, 30), (4, 10), (5, 10), (6, 10), (7, 10)]),
    "tags": ({"shop": "BIGINT", "tag": "VARCHAR"}, [(1, "a"), (1, "a"), (2, "b")])}
FROM = "FROM offers o JOIN shops sh ON sh.id = o.shop JOIN vendors v ON o.vendor = v.id WHERE sh.area = 'a' AND v.active"
READ_ONCE = [
    # The subquery reads the rows that the join around it has, or others.
    *(f"SELECT o.vendor, (SELECT {value} FROM vendors w JOIN offers AS i(s, v, a, amount) ON w.id = i.v WHERE w.active AND i.s = sh.id) AS x {FROM}"
      for value in ("min(amount)", "max(amount)", "count(*)", "count(amount)")),
    "SELECT o.vendor, (SELECT count(*) FROM offers i WHERE i.shop = sh.id AND i.vendor <> 20) AS n FROM offers o JOIN shops sh ON sh.id = o.shop WHERE sh.area = 'a' AND o.vendor <> 20",
    *(f"SELECT o.vendor, (SELECT min(i.price) FROM offers i JOIN vendors w ON {on} WHERE {where} AND i.shop = sh.id) AS price {FROM}"
      for on, where in (("i.vendor = w.id", "NOT w.active"), ("i.alt = w.id", "w.active"), ("i.vendor = w.id", "w.active AND i.price > 5"),
                        ("i.vendor = w.id", "w.active AND i.vendor = o.vendor"))),
    # The key of the lookup is not unique.
    "SELECT (SELECT count(*) FROM offers i JOIN vendors w ON i.vendor = w.id WHERE i.shop = t.shop AND w.active) AS n "
    "FROM offers o JOIN vendors v ON o.vendor = v.id JOIN tags t ON o.shop = t.shop WHERE v.active AND t.tag = 'a'",
    # A key of two columns. A lookup by both may drop some of a shop's offers.
    "SELECT o.vendor, (SELECT count(*) FROM offers i JOIN vendors w ON w.id = i.alt WHERE i.shop = b.shop AND i.vendor = b.vendor) AS n "
    "FROM bins b JOIN offers o ON o.shop = b.shop AND o.vendor = b.vendor JOIN vendors v ON v.id = o.alt WHERE b.shop = 1",
    "SELECT o.vendor, (SELECT count(*) FROM offers i JOIN vendors w ON w.id = i.vendor WHERE i.shop = b.shop) AS n "
    "FROM bins b JOIN offers o ON o.shop = b.shop AND o.vendor = b.vendor JOIN vendors v ON v.id = o.vendor WHERE b.shop = 1",
    *(f"SELECT o.shop, (SELECT min(i.price) {inner}) AS lo, (SELECT count(*) {inner}) AS n, (SELECT i.price {inner}) AS price FROM offers o {join}WHERE o.shop IS NULL"
      for inner in ("FROM offers i JOIN empty e ON e.k = i.vendor WHERE i.shop = o.shop",) for join in ("", "JOIN empty z ON z.k = o.shop ")),
    *(f"SELECT o.vendor {FROM} AND (SELECT count(*) FROM offers i JOIN vendors w ON w.id = i.vendor WHERE i.shop = sh.id AND w.active) = 3 AND {condition}"
      for condition in ("NOT EXISTS (SELECT 1 FROM offers x WHERE x.shop = sh.id AND x.vendor = o.vendor AND x.price < 5)",
                        "o.vendor NOT IN (SELECT x.vendor FROM offers x WHERE x.shop = sh.id AND x.price < 5)"))]

# NOT IN over columns that are declared NOT NULL. The expression around one can still give a NULL.
ITEMS = {
    "items": ({"id": "INTEGER NOT NULL"}, [(1,), (2,)]), "returned": ({"id": "INTEGER NOT NULL"}, [(1,), (1,), (3,)]),
    "stock": ({"item": "INTEGER NOT NULL", "site": "BIGINT", "lane": "BIGINT"}, [(1, 1, 1), (2, 1, 1), (2, 1, 1), (3, None, 1), (4, 2, 1)]),
    "sold": ({"item": "INTEGER NOT NULL", "site": "BIGINT", "lane": "BIGINT"}, [(1, 1, 1), (1, 1, 1), (3, None, 1), (4, 2, 2)])}
NOT_IN = [
    *(f"SELECT id FROM items WHERE {probe} NOT IN (SELECT {value} FROM returned{where})" for where in ("", " WHERE id < 0")
      for probe, value in (("id", "id"), ("NULLIF(id, 2)", "id"), ("id", "NULLIF(id, 1)"), ("id", "try_cast('bad' AS INTEGER)"))),
    "SELECT id FROM items WHERE id NOT IN (SELECT 10 % (id - 1) FROM returned WHERE id > 1)",
    *(f"SELECT item FROM stock o WHERE item NOT IN (SELECT i.item FROM {sold} i{where})" for sold in ("sold", "(SELECT * FROM sold UNION ALL SELECT * FROM sold)")
      for where in ("", " WHERE i.site = o.site AND i.lane = o.lane"))]

# A group and a value for all groups can read the same filtered join, or have to read their own.
DEPARTMENTS = {
    "departments": ({"id": "BIGINT", "region": "VARCHAR"}, [(1, "a"), (2, "a"), (3, "b")]),
    "other": ({"id": "BIGINT", "region": "VARCHAR"}, [(1, "b"), (2, "b"), (3, "a")]),
    "zones": ({"code": "VARCHAR", "zone": "BIGINT"}, [("a", 10), ("b", 20)]),
    "items": ({"dept": "BIGINT", "alt": "BIGINT", "price": "BIGINT"}, [(1, 17, 5), (1, 3, 5), (1, 3, None), (2, 2, 3), (2, 2, None), (3, 1, 50), (None, 3, 9), (4, 4, 1)])}
FOR_ALL = [
    "SELECT max(p) FROM items AS i(d, a, p) JOIN departments AS r ON i.d = r.id WHERE r.region = 'a'",
    "SELECT max(price) FROM items JOIN departments ON dept = id WHERE region = 'b'",
    "SELECT max(price) FROM items JOIN departments ON alt = id WHERE region = 'a'",
    "SELECT max(price) FROM items JOIN departments ON dept = id WHERE region = 'a' AND price > 20",
    "SELECT max(price) FROM items JOIN other ON dept = id WHERE region = 'a'",
    "SELECT max(price) FROM items JOIN departments ON dept = id WHERE region = 'a' AND alt = id AND dept = 1",
    "SELECT count(*) + 1 FROM items JOIN departments ON dept = id WHERE region = 'a'"]


def start(file, tables, whole="int32", keys=None):
    file.whole = whole
    for name, (columns, rows) in tables.items():
        file.table(name, columns, rows)
    if keys:
        file.statement("CREATE TABLE empty (k BIGINT)")
    for name, key in (keys or {}).items():
        file.key(name, *key.split())


def groupings(file):
    start(file, SHOPS, "int64", {"empty": "k", "shops": "id", "regions": "code", "branches": "id"})
    for one in file.all(value=VALUES, condition=CONDITIONS):
        file.query(f"SELECT id, {one['value']} AS x FROM shops JOIN sales ON id = shop WHERE {one['condition']} GROUP BY id")
    for query in OTHER_TABLES:
        file.query(query)
    # Both keys are one number as DOUBLE, although only the first of them qualifies.
    big = 2**53
    file.table("accounts", {"id": "BIGINT"}, [(big,), (big + 1,), (2,), (3,)])
    file.key("accounts", "id")
    file.table("bills", {"account": "BIGINT", "price": "BIGINT"}, [(big, 10), (big + 1, 1)])
    file.query("SELECT id, sum(price) AS total FROM accounts JOIN bills ON account = id "
               "WHERE cast(id AS DOUBLE) IN (SELECT account FROM bills GROUP BY account HAVING sum(price) > 5) GROUP BY id", ["id int64", "total int64"], [(big, 10), (big + 1, 1)])
    # A sum that overflows in a group that the lookup does not have.
    charges = "SELECT id, sum(amount) AS total FROM shops JOIN charges ON id = shop WHERE id IN (SELECT shop FROM charges GROUP BY shop HAVING sum(amount) > 0) GROUP BY id"
    file.statement("CREATE TABLE charges (shop BIGINT, amount DECIMAL(38, 0))")
    file.query(charges)
    file.statement(f"INSERT INTO charges VALUES (7, {'9' * 38}), (7, 1)")
    file.refused("Invalid", "overflow", charges)


def kept_side(file):
    """Grouping by a key of the side of an outer join that keeps its rows."""
    start(file, STORES, "int64", {"empty": "k", "stores": "id", "bins": "site slot"})
    for query in KEPT_SIDE:
        file.query(query)
    # Rows that match nothing do not overflow.
    file.statement(f"CREATE TABLE debits AS SELECT store::BIGINT AS store, amount::DECIMAL(38, 0) AS amount FROM (VALUES (1, 1), (1, 2), (2, NULL), (7, {'9' * 38}), (7, 1)) t(store, amount)")
    file.query("SELECT id, sum(amount) AS total FROM stores LEFT JOIN debits ON id = store GROUP BY id")


def read_once(file):
    start(file, OFFERS, "int64", {"empty": "k", "shops": "id", "vendors": "id", "bins": "shop vendor"})
    for query in READ_ONCE:
        file.query(query)
    # Only the rows that the outer query has can overflow.
    file.statement(f"CREATE TABLE fees AS SELECT shop::BIGINT AS shop, vendor::BIGINT AS vendor, amount::DECIMAL(38, 0) AS amount FROM (VALUES (1, 10, 3), (2, 10, {'9' * 38}), (2, 10, 1), "
                   f"(1, 20, 1), (NULL, 10, {'9' * 38})) t(shop, vendor, amount)")
    fees = "SELECT (SELECT sum(i.amount) FROM fees i JOIN vendors w ON i.vendor = w.id WHERE i.shop = sh.id AND w.active) AS total FROM fees f JOIN shops sh ON f.shop = sh.id " \
           "JOIN vendors v ON f.vendor = v.id WHERE v.active AND sh.area = "
    file.query(fees + "'a'")
    file.refused("Invalid", "overflow", fees + "'b'")


def for_all(file):
    start(file, DEPARTMENTS, "int64", {"departments": "id", "other": "id", "zones": "code"})
    for value in FOR_ALL:
        groups = "SELECT dept, sum(price) AS total{} FROM items JOIN departments ON dept = id WHERE region = 'a' GROUP BY dept{}"
        file.query(groups.format("", f" HAVING sum(price) > ({value})"))
        file.query(groups.format(f", ({value}) AS x", ""))
    joined = "FROM items, departments, zones WHERE dept = id AND region = code AND zone = 10"
    for part in (2, 5):
        file.query(f"SELECT dept, sum(price) AS total {joined} GROUP BY dept HAVING sum(price) > (SELECT sum(alt) {joined}) / {part}")
    file.statement(f"CREATE TABLE fees AS SELECT dept::BIGINT AS dept, amount::DECIMAL(38, 0) AS amount FROM (VALUES (1, {'9' * 38}), (1, 1), (2, 2)) t(dept, amount)")
    fees = "FROM fees JOIN departments ON dept = id WHERE region = 'a'"
    file.refused("Invalid", "overflow", f"SELECT dept {fees} GROUP BY dept HAVING count(*) > (SELECT sum(amount) {fees})")


def not_in(file):
    start(file, ITEMS)
    for query in NOT_IN:
        file.query(query)
    file.refused("Invalid", "division by zero", "SELECT id FROM items WHERE id NOT IN (SELECT 10 % (id - 1) FROM returned)")


FILES = {"groupings": groupings, "kept_side": kept_side, "read_once": read_once, "for_all": for_all, "not_in": not_in}

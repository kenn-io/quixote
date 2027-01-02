"""Conditions that can fail keep their place among the others and beside the joins. All others may move."""

TABLES = [
    "sales AS SELECT (i % 10)::BIGINT AS day, (i % 12)::BIGINT AS item, (i % 7)::BIGINT AS shop, i::DOUBLE / 4 AS price FROM range(60) t(i)",
    "days AS SELECT i::BIGINT AS day, i // 3 AS month FROM range(10) t(i)",
    "items AS SELECT i::BIGINT AS item, (10 + i % 5) || '-' || i AS code, CASE WHEN i < 11 THEN '7' ELSE 'x' END AS text, i::DOUBLE AS most, i % 4 AS pack FROM range(12) t(i)",
    "shops AS SELECT i::BIGINT AS shop, (10 + i) || '999' AS zip, i::BIGINT AS size, i::DECIMAL(12, 2) AS rate FROM range(7) t(i)"]
JOIN = "FROM days, sales, items, shops WHERE days.day = sales.day AND sales.item = items.item AND sales.shop = shops.shop"
FREE = ["code <> zip", "substring(code, 1, 2) <> substring(zip, 1, 2)", "left(code, 2) <> right(zip, 2)", "most <= 0.5 * price", "pack + size > 1", "rate <= 0.5e0 * price",
        "(pack + size) % 3 > 0"]
FAILS = [
    ("price // pack > size", "division by zero"),
    ("price * 4 >= 0 AND size % pack >= 0", "division by zero"),
    ("CAST(text AS INTEGER) > size", "a string cannot be converted to int32"),
    ("CAST(most * 1e10 AS INTEGER) > size", "overflow"),
    ("CAST(pack AS DECIMAL(38, 0)) * CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)) > size", "overflow")]
# Beside each is a condition that cannot fail and keeps the same rows.
GUARDED = [
    ("pack <> 0 AND size // pack >= 0", "pack <> 0"),
    ("pack + 0 <> 0 AND (size + 1) // pack >= 0", "pack <> 0"),
    ("text <> 'x' AND substring(code, 1, 1) = '1' AND CAST(text AS INTEGER) > size", "text <> 'x' AND size < 7")]

# Only parts of kind 0 to 4 are for sale, and only the kinds 7 and 8 have no divisor. So the join of parts and kinds alone would fail, although it
# leaves the fewest rows. Beside a condition that can fail, the joins stay in the order of FROM.
PARTS = [
    "parts AS SELECT i::BIGINT AS part, i % 10 AS kind, i + 100 AS weight FROM range(400) t(i)",
    "offers AS SELECT i::BIGINT AS part FROM range(400) t(i) WHERE i % 10 < 5",
    "kinds AS SELECT i AS kind, CASE WHEN i < 7 THEN i + 1 ELSE 0 END AS divisor, '7' || CASE WHEN i < 7 THEN '' ELSE 'x' END AS text FROM range(4, 9) t(i)"]
IN_ORDER = [("weight // divisor > 40", "weight // nullif(divisor, 0) > 40"), ("weight % divisor = 1", "weight % nullif(divisor, 0) = 1"),
            ("CAST(text AS INTEGER) + weight > 200", "TRY_CAST(text AS INTEGER) + weight > 200")]


def conditions(file):
    for table in TABLES:
        file.statement(f"CREATE TABLE {table}")
    for more in ("", " AND days.day = 3"):
        for condition in FREE:
            file.query(f"SELECT count(*) AS n, min(price) AS lowest {JOIN}{more} AND {condition}")
        for condition, other in GUARDED:
            query = f"SELECT count(*) AS n, min(price) AS lowest {JOIN}{more} AND "
            file.query(query + condition, duckdb=query + other)
    for table in PARTS:
        file.statement(f"CREATE TABLE {table}")
    for condition, other in IN_ORDER:
        query = "SELECT count(*) AS n, min(weight) AS lowest FROM parts, offers, kinds WHERE parts.part = offers.part AND parts.kind = kinds.kind AND "
        file.query(query + condition, duckdb=query + other)
    for condition, message in FAILS:
        file.refused("Invalid", message, f"SELECT count(*) {JOIN} AND {condition}")


FILES = {"conditions": conditions}

"""Simple conditions of a WHERE can run before a costly one, and the statistics of a file count for all of them. Neither the answer nor an error may depend
on how they are written, except that a condition protects those after it from the rows that it drops."""
import itertools

import pyarrow as pa

ROWS = 4000
CONDITIONS = [
    "regexp_matches(words, 's[a-z]+ [fd]')", "id % 100 < 60", "upper(mode) LIKE '%AI%'", "words LIKE '%foxes%'", "id > 700", "mode <> 'AIR'", "length(words) > 13",
    "coalesce(words LIKE 'quick%', false)", "NOT regexp_matches(words, 'x')"]
NUMBER = "CAST(digits AS INTEGER) < 3"
# Conditions in front that keep the texts away that are no numbers, and the rows. DuckDB computes some of these casts first, and fails.
SAFE = {
    "digits <> 'none' AND {}": [1, 2], "regexp_matches(digits, '^[0-9]+$') AND {}": [1, 2], "length(digits) <> 4 AND {} AND id > 1": [2],
    "regexp_matches(digits, '^[0-9]+$') AND {} AND mode = 'SHIP' AND id > 1": [2], "regexp_matches(words, 'x') AND id < 0 AND {}": [], "id < 5 AND upper(mode) <> 'AIR' AND {}": [1, 2]}
# A cheap condition after the one that fails does not keep them away.
FAILS = ["{} AND digits <> 'none'", "{} AND id < 0", "id >= 0 AND {} AND id < 0 AND mode = 'AIR'", "length(mode) > 2 AND {} AND id < 0"]
# The same for a condition so costly that a cheap one behind it runs first, if neither can fail.
COSTLY = "regexp_matches(CAST(CAST(digits AS INTEGER) AS VARCHAR), '7')"


def conditions(file):
    table = pa.table({
        "id": pa.array(range(ROWS), pa.int64()), "digits": [str(i) if i % 5 else "none" for i in range(ROWS)],
        "words": [None if i % 11 == 0 else ("special foxes", "quick requests", "Special deposits")[i % 3] for i in range(ROWS)], "mode": [("AIR", "RAIL", "SHIP", "TRUCK")[i % 4] for i in range(ROWS)]})
    file.parquet("dictionary", table, row_group_size=500)
    file.parquet("plain", table, use_dictionary=False, data_page_size=1000, write_batch_size=100, write_page_index=True)
    file.statement("CREATE TABLE stored AS SELECT * FROM plain")
    # The rows of a subquery with a limit reach the filter through a channel.
    sources = ["dictionary", "plain", "stored", f"(SELECT * FROM stored LIMIT {ROWS}) AS t"]
    for number, chosen in enumerate(itertools.permutations(CONDITIONS, 3)):
        file.query(f"SELECT count(*) AS n, sum(id)::BIGINT AS s, max(id) AS m FROM {sources[number % len(sources)]} WHERE {' AND '.join(chosen)}")
    # As values.
    for number, (a, b) in enumerate(itertools.permutations(CONDITIONS, 2)):
        file.query(f"SELECT {a} AND {b} AS both, {a} OR {b} AS one, count(*) AS n, sum(id)::BIGINT AS s FROM {sources[number % len(sources)]} GROUP BY 1, 2")
    for source, (condition, rows) in itertools.product(sources, SAFE.items()):
        file.query(f"SELECT id FROM {source} WHERE {condition.format(NUMBER)} ORDER BY id", ["id int64"], [(row,) for row in rows])
    for source in sources:
        file.refused("Invalid", "a string cannot be converted to int32", *(condition.format(NUMBER) for condition in FAILS), form=f"SELECT id FROM {source} WHERE {{}}")
        file.refused("Invalid", "a string cannot be converted to int32", f"{COSTLY} AND id < 0", f"{COSTLY} OR id >= 0", form=f"SELECT {{}} AS x FROM {source}")
        file.refused("Invalid", "a string cannot be converted to int32", f"{COSTLY} AND id < 0", f"{COSTLY} OR id >= 0", form=f"SELECT id FROM {source} WHERE {{}}")


# Conditions that fail for a row with g = 1, with values that do not fail, one that does, and the error.
FORMS = {
    "CAST(v AS INTEGER) > 3": ("VARCHAR", ["1", "12"], "abc", "a string cannot be converted to int32"), "10 // v > 3": ("INTEGER", [1, 5], 0, "division by zero"),
    "strptime(v, '%Y-%m-%d') > TIMESTAMP '2020-06-01'": ("VARCHAR", ["2020-01-01", "2021-05-05"], "x", "strptime"), "9000000000000000000000000000000000000::DECIMAL(38, 0) * v > 3": ("DECIMAL(38, 0)", [0, 2], 10**30, "overflow"),
    "v + v > 5": ("INTEGER", [1, 5], 2**31 - 1, "overflow")}
# {A} is written first. One of the two is g = 0, which rules out all rows that fail.
PLACES = [
    "SELECT id AS x FROM {t} WHERE {A} AND {B} ORDER BY 1", "SELECT id AS x FROM {t} WHERE ({A} AND {B}) OR id = 1 ORDER BY 1", "SELECT id AS x FROM {t} WHERE NOT (NOT ({A}) OR NOT ({B})) ORDER BY 1",
    "SELECT id AS x FROM {t} WHERE ({A} AND {B}) IS TRUE ORDER BY 1", "SELECT CASE WHEN {A} AND {B} THEN id ELSE -1 END AS x FROM {t} ORDER BY id",
    "SELECT CASE WHEN NOT ({A}) OR NOT ({B}) THEN id ELSE -1 END AS x FROM {t} ORDER BY id", "SELECT CASE WHEN g = 0 THEN {C} END AS x FROM {t} ORDER BY id",
    "SELECT coalesce(CASE WHEN g = 1 THEN false END, {C}) AS x FROM {t} ORDER BY id", "SELECT {A} AND {B} AS x FROM {t} ORDER BY id", "SELECT NOT ({A}) OR NOT ({B}) AS x FROM {t} ORDER BY id",
    "SELECT count(*) FILTER (WHERE {A} AND {B}) AS x FROM {t}", "SELECT count(*) FILTER (WHERE {A} AND {B}) AS x FROM {t} GROUP BY id % 5 ORDER BY id % 5",
    "SELECT sum(CASE WHEN {A} AND {B} THEN 1 ELSE 0 END)::BIGINT AS x FROM {t}", "SELECT count(*) FILTER (WHERE {A} AND {B}) OVER (ORDER BY id) AS x FROM {t} ORDER BY id",
    "SELECT a.id AS x FROM {t} AS a JOIN ids ON a.one = ids.id AND {A} AND {B} ORDER BY 1", "SELECT a.id AS x FROM {t} AS a JOIN ids ON a.id = ids.id AND ({A} AND ids.zero = 0) AND {B} ORDER BY 1",
    "SELECT count(ids.id) AS x FROM {t} AS a LEFT JOIN ids ON a.id = ids.id AND {A} AND {B}", "SELECT id AS x FROM {t} GROUP BY id, g, v HAVING {A} AND {B} ORDER BY 1",
    "SELECT id AS x FROM ids WHERE EXISTS (SELECT 1 FROM {t} AS a WHERE a.id = ids.id AND {A} AND {B}) ORDER BY 1", "SELECT id AS x FROM {t} ORDER BY {A} AND {B}, id",
    "SELECT count(*) AS x FROM {t} GROUP BY {A} AND {B} ORDER BY 1"]


def guards(file):
    """An error counts only for a row that the other conditions keep, wherever the conditions are and whichever is written first."""
    rows, out = 300, lambda i: i % 7 == 3
    file.statement(f"CREATE TABLE ids AS SELECT range AS id, 0 AS zero FROM range({rows})")
    for number, (condition, (kind, good, bad, message)) in enumerate(FORMS.items()):
        columns, name = {"id": "BIGINT", "g": "INTEGER", "one": "BIGINT", "v": kind}, f"t{number}"
        values = lambda wrong: [(i, int(out(i)), 1, wrong if out(i) else good[i % 2]) for i in range(rows)]  # noqa: E731
        file.table(name, columns, values(bad))
        if file.duckdb:  # Its answers are those over a table where these rows have a value that does not fail.
            file.duckdb.execute(f"DELETE FROM {name}")
            file.duckdb.executemany(f"INSERT INTO {name} VALUES (?, ?, ?, ?)", values(good[0]))
        for place in PLACES:
            for first, second in ((condition, "g = 0"), ("g = 0", condition)):
                if "{A}" in place or first == condition:
                    file.query(place.replace("{A}", first).replace("{B}", second).replace("{C}", condition).replace("{t}", name))
        # A row that the others keep still fails.
        for other in ("id >= 0", "g = 1", "(g = 1 OR id = 4)"):
            file.refused("Invalid", message, *(f"{a} AND {b}" for a, b in ((condition, other), (other, condition))), form=f"SELECT id FROM {name} WHERE {{}}")
            file.refused("Invalid", message, *(f"{a} AND {b}" for a, b in ((condition, other), (other, condition))), form=f"SELECT CASE WHEN {{}} THEN 1 END AS x FROM {name}")


FILES = {"conditions": conditions, "guards": guards}

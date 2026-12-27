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


FILES = {"conditions": conditions}

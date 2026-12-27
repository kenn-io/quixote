"""Groups by a struct that the query makes: the plan groups by its fields and puts the struct together above."""
FIELDS = [
    {"a": "x"}, {"a": "x", "b": "y"}, {"a": "x", "b": "x"}, {"a": "x + 1", "b": "upper(y)"}, {"a": "7", "b": "y", "c": "NULL"},
    {"a": "d > 1", "b": "CAST(v AS DECIMAL(9, 2)) / 2", "c": "DATE '2024-01-01' + CAST(v % 2 AS INTEGER)"}]
VALUES = ["sum(v) AS p, count(*) AS q", "count(DISTINCT v) AS p, count(DISTINCT y) AS q, sum(v) AS r", "count(DISTINCT v) AS p", "string_agg(y, ',' ORDER BY v) AS p, median(v) AS q, first(v ORDER BY v) AS r", "max({'c': v}) AS p"]
QUERIES = [
    # A grouping set without the struct has a NULL and no struct of NULLs.
    "SELECT {'a': x, 'b': y} AS k, sum(v) AS s FROM t GROUP BY ROLLUP ({'a': x, 'b': y})", "SELECT {'a': 7} AS k, count(*) AS n FROM t WHERE false GROUP BY 1",
    # A list or a struct inside keeps the key whole. Beside it another struct can be taken apart.
    "SELECT {'a': x, 'l': [x, 1]} AS k, {'b': y} AS s, [x] AS l, x, max(v) AS m FROM t GROUP BY 1, 2, 3, 4",
    # Names that the plan uses itself.
    "SELECT k, _field_0 % 2 AS _field_1, max(_field_0) AS _field_0_, k.a FROM (SELECT {'a': x, 'b': y} AS k, v AS _field_0 FROM t) GROUP BY k, 2",
    # NaNs are one group.
    "SELECT ({'a': d}).a AS a, sum(v) AS s FROM t WHERE d <> 0 GROUP BY {'a': d}"]


def keys(file):
    file.table("t", {"x": "BIGINT", "y": "VARCHAR", "d": "DOUBLE", "v": "BIGINT"}, [(1, "a", 0.0, 1), (1, "a", "-0.0", 2), (2, "b", "nan", 3), (None, None, "nan", 4), (None, None, None, 5), (2, None, 1.5, 6)])
    for fields in FIELDS:
        pack = "{" + ", ".join(f"'{name}': {value}" for name, value in fields.items()) + "}"
        for values in VALUES:
            # A field that is a bare NULL is an INTEGER here and has no type in DuckDB.
            file.query(f"SELECT {pack} AS k, {values} FROM t GROUP BY 1", lambda theirs: [(name, kind.replace(": null", ": int32")) for name, kind in theirs], whole="int64")
    for query in QUERIES:
        file.query(query, whole="int64")
    # Both zeros are one group, which has the name 0.0.
    file.answer("SELECT {'a': d} AS k, sum(v) AS s FROM t WHERE d = 0 GROUP BY 1", [("k", "struct<a: float64>"), ("s", "int64")], [["{a: 0.0}", "3"]])
    file.refused("Invalid", "invalid integer division", "SELECT {'a': 10 // (v - 3)} AS k, count(*) FROM t GROUP BY 1")


FILES = {"keys": keys}

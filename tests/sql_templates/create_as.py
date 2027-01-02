"""CREATE TABLE ... AS SELECT: its columns take NULLs, whatever they are made from."""
WITH_NUMBERS = ["SELECT 1 AS k, 'x' AS s, true AS v", "SELECT count(*) AS k, coalesce(max(s), '') AS s, 1 AS v FROM strict", "SELECT * FROM (VALUES (1, 'x', 2), (2, 'y', 3)) AS v(k, s, v)"]
QUERIES = WITH_NUMBERS + [
    "SELECT * FROM strict", "SELECT * FROM strict WHERE k > 1", "SELECT -k AS k, s, v FROM strict ORDER BY k LIMIT 2", "SELECT s, count(*) AS c, count(v) AS n FROM strict GROUP BY s",
    "SELECT DISTINCT k, s, k AS v FROM strict", "SELECT a.k, b.s, row_number() OVER (ORDER BY a.k) AS v FROM strict a JOIN strict b USING (k)",
    "SELECT k, s, k AS v FROM strict UNION ALL SELECT 9::INTEGER, 'z', 9::INTEGER", "SELECT * FROM strict WHERE false"]
# A value, and one of the same type with a NULL inside.
PARTS = {"struct_pack(x := 1::BIGINT)": "struct_pack(x := NULL)", "struct_pack(p := struct_pack(x := 1::BIGINT))": "struct_pack(p := struct_pack(x := NULL))", "[1::BIGINT]": "[CAST(NULL AS BIGINT)]",
         "list(1::BIGINT)": "list(CAST(NULL AS BIGINT))"}


def nulls(file):
    file.table("strict", {"k": "INTEGER NOT NULL", "s": "VARCHAR NOT NULL", "v": "INTEGER"}, [(3, "c", None), (1, "a", 10), (2, "b", 20)])
    for create in ("CREATE TABLE", "CREATE TEMP TABLE", "CREATE OR REPLACE TABLE"):
        for query in QUERIES:
            if create == "CREATE OR REPLACE TABLE":
                # What the old table did not take, the new one does.
                file.statement(f"{create} made (k INTEGER NOT NULL, s VARCHAR NOT NULL, v INTEGER NOT NULL)")
            file.statement(f"{create} made AS {query}")
            whole = "int64" if query in WITH_NUMBERS else "int32"
            file.query("SELECT * FROM made", whole=whole)
            file.statement("INSERT INTO made VALUES (NULL, NULL, NULL)", 1)
            file.query("SELECT * FROM made", whole=whole)
            if create != "CREATE OR REPLACE TABLE":
                file.statement("DROP TABLE made")
    file.statement("UPDATE made SET k = NULL")
    # The columns of the other table are as they were declared.
    file.refused("Invalid", "non-nullable field contains nulls", "INSERT INTO strict VALUES (NULL, 'd', 1)", "INSERT INTO strict VALUES (4, NULL, 1)")
    file.query("SELECT * FROM strict")
    for value, other in PARTS.items():
        file.statement(f"CREATE OR REPLACE TABLE parts AS SELECT {value} AS v")
        file.statement(f"INSERT INTO parts SELECT {other}", 1)
        file.query("SELECT * FROM parts", nosort=True)


def excluded(file):
    """OR REPLACE and IF NOT EXISTS."""
    file.statement("CREATE TABLE t AS SELECT 1 AS a")
    for what in ("TABLE {} t AS SELECT 2 AS a", "TABLE {} t (a INT)", "VIEW {} t AS SELECT 2 AS a", "TEMP TABLE {} t AS SELECT 2 AS a"):
        file.refused("Invalid", "either OR REPLACE or IF NOT EXISTS", "CREATE OR REPLACE " + what.format("IF NOT EXISTS"))
        file.query("SELECT * FROM t", whole="int64")
    file.statement("CREATE TABLE IF NOT EXISTS t AS SELECT 2 AS a")
    file.query("SELECT * FROM t", whole="int64")


FILES = {"nulls": nulls, "excluded": excluded}

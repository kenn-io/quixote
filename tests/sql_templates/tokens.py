"""What follows a value in the text of a statement: digits after an underscore, an alias, ISNULL and NOTNULL, and the words before JOIN."""
NUMBERS = ["1_000", "1_000_000", "9_223_372_036_854_775_807", "1_000.500_1", ".5_0", "1_0e1_0", "1e+1_0"]
TOUCHING = {
    "0x10": ["SELECT 0x10", "SELECT k + 0x10 FROM t", "SELECT n FROM (SELECT 0x10) q(n)"], "0b101": ["SELECT 0b101 FROM t"], "0o17": ["SELECT 0o17, 2"], "1abc": ["SELECT 1abc"], "1.5abc": ["SELECT 1.5abc"],
    "1e5x": ["SELECT 1e5x"], "1_": ["SELECT 1_"], "1__000": ["SELECT 1__000"], "1_000_": ["SELECT 1_000_"], "1._5": ["SELECT 1._5"]}
QUERIES = [
    "SELECT k FROM u ORDER BY k LIMIT 0_1 OFFSET 0_1", "SELECT CAST(DATE '2024-01-01' + INTERVAL 1_0 DAY AS DATE) AS d",
    # An alias after a number needs a boundary, but a keyword may touch it.
    "SELECT 1 x10", "SELECT 1 AS x10", 'SELECT 1"x10"', "SELECT 1/**/x10", "SELECT (1)x10",
    "SELECT CASE WHEN 1=1and 2=2then 3else 4end AS x", "SELECT 5from u where k=1or k=2order by 1limit 1", "SELECT CAST(DATE '2024-01-01' + INTERVAL 1day AS DATE) AS d",
    "SELECT k ISNULL AS x, k NOTNULL AS y, k + 1 ISNULL AS missing, NOT k ISNULL AS z FROM t ORDER BY k",
    "SELECT k FROM t WHERE k NOTNULL AND k > 1", "SELECT count(*) AS n FROM t WHERE k ISNULL OR k = 1",
    # Looser than a comparison: (FALSE = NULL) ISNULL, not FALSE = (NULL ISNULL).
    "SELECT FALSE = NULL ISNULL AS x",
    # After the whole of another comparison with IS.
    "SELECT 2 IS DISTINCT FROM NULL ISNULL AS x, 2 IS DISTINCT FROM 2 NOTNULL AS y, 2 IS NOT DISTINCT FROM NULL IS NULL AS z",
    # Tighter than NOT, also before EXISTS.
    "SELECT NOT EXISTS (SELECT 1) ISNULL AS x", "SELECT NOT EXISTS (SELECT 1 WHERE FALSE) NOTNULL AS x", "SELECT NOT NOT EXISTS (SELECT 1) ISNULL AS x",
    "SELECT count(*) AS n FROM t WHERE NOT EXISTS (SELECT 1) ISNULL", "SELECT NOT EXISTS (SELECT 1) IS NULL AS x", "SELECT NOT EXISTS (SELECT 1) IN (TRUE, FALSE) AS x",
    "SELECT NOT EXISTS (SELECT 1) IS DISTINCT FROM NULL AS x", "SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k) ISNULL ORDER BY k",
    "SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k) AND k NOTNULL"]
JOINS = ["ASOF JOIN", "ASOF INNER JOIN", "ASOF LEFT JOIN", "ASOF SEMI JOIN", "ASOF ANTI JOIN"]
NOT_SUPPORTED = {"ASOF RIGHT JOIN": "ASOF RIGHT JOIN and ASOF FULL JOIN are not supported", "ASOF FULL JOIN": "ASOF RIGHT JOIN and ASOF FULL JOIN are not supported", "POSITIONAL JOIN": "POSITIONAL JOIN is not supported"}


def tokens(file):
    file.table("t", {"k": "BIGINT"}, [(1,), (None,), (3,)])
    file.table("u", {"k": "BIGINT", "w": "BIGINT"}, [(1, 10), (2, 20)])
    for number in NUMBERS:
        # The value reaches expressions and clauses, not only the SELECT list.
        file.query(f"SELECT {number} AS n, -{number} AS m WHERE {number} > 0", whole="int64")
    for query in QUERIES:
        file.query(query, whole="int64")
    # These are names in other places.
    file.query("SELECT 1_000", ["1_000 int64"], [(1000,)])
    file.query("SELECT asof.w FROM u AS asof ORDER BY asof.w", ["w int64"], [(10,), (20,)])
    file.query("SELECT positional.w FROM u positional WHERE positional.k = 2", ["w int64"], [(20,)])
    file.query("SELECT isnull, notnull, isnull + notnull AS n FROM (SELECT 7 AS isnull, 8 AS notnull) q", ["isnull int64", "notnull int64", "n int64"], [(7, 8, 15)])
    for number, statements in TOUCHING.items():
        file.refused("Invalid", f"invalid number '{number}'", *statements)
    file.refused("Invalid", "invalid parameter '$1abc'", "SELECT $1abc")
    # Read as an alias, the word would leave an ordinary equality join behind, which finds one row fewer: 3 has no equal k, but one before it.
    for left in ("t", "t a", "(SELECT * FROM t)"):
        for join in JOINS:
            file.query(f"SELECT count(*) AS n FROM {left} {join} u USING (k)", whole="int64")
        for join, message in NOT_SUPPORTED.items():
            file.refused("NotImplemented", message, f"SELECT w FROM {left} {join} u USING (k)")


FILES = {"tokens": tokens}

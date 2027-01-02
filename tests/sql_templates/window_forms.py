"""Where a window can stand in a statement: over aggregates, in QUALIFY, by name in WINDOW, several in one statement, and what is refused."""
import itertools

EIGHT = {"id": "BIGINT", "region": "VARCHAR", "amount": "BIGINT"}
SALES = [(1, "a", 10), (2, "a", 10), (3, "b", 20), (4, "b", 5), (5, "c", None), (6, "c", None), (7, None, 20), (8, "d", 25)]
SIX = [(1, "a", 10), (2, "a", 10), (3, "a", None), (4, "b", 20), (5, "b", 5), (6, None, 15)]

OVER_AGGREGATES = [
    # Ties, NULL group key, all-NULL group (NULL sum sorts last by default).
    "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS r, dense_rank() OVER (ORDER BY sum(amount) DESC) AS dr FROM sales GROUP BY region ORDER BY region",
    "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC NULLS FIRST) AS r FROM sales GROUP BY region ORDER BY region",
    # Tiebreaker with GROUP BY key and navigation over aggregate.
    "SELECT region, sum(amount) AS s, row_number() OVER (ORDER BY sum(amount) DESC, region) AS rn, lag(sum(amount), 1, 0) OVER (ORDER BY sum(amount) DESC, region) AS prev_s, sum(sum(amount)) OVER (ORDER BY sum(amount) DESC) AS running_s FROM sales GROUP BY region ORDER BY rn",
    # Aggregate in PARTITION BY and compound expressions in PARTITION BY / ORDER BY.
    "SELECT region, count(*) AS cnt, sum(amount) AS s, rank() OVER (PARTITION BY count(*) ORDER BY sum(amount) DESC) AS r FROM sales GROUP BY region ORDER BY region",
    "SELECT region, rank() OVER (PARTITION BY sum(amount) > 20 ORDER BY count(*) DESC, region) AS r FROM sales GROUP BY region ORDER BY region",
    # FILTER and COUNT(DISTINCT ...) inside window specification.
    "SELECT region, rank() OVER (ORDER BY sum(amount) FILTER (WHERE amount > 5) DESC) AS r FROM sales GROUP BY region ORDER BY region",
    "SELECT region, rank() OVER (ORDER BY count(DISTINCT amount) DESC) AS r FROM sales GROUP BY region ORDER BY region",
    # HAVING runs before the window function; DISTINCT runs after.
    "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS r FROM sales GROUP BY region HAVING count(*) > 1 ORDER BY region",
    "SELECT DISTINCT rank() OVER (ORDER BY sum(amount) DESC) AS r FROM sales GROUP BY region ORDER BY r",
    # Window over aggregate in ORDER BY, and matching SELECT expression.
    "SELECT region, sum(amount) AS s FROM sales GROUP BY region ORDER BY rank() OVER (ORDER BY sum(amount) DESC), region",
    "SELECT region, rank() OVER (ORDER BY sum(amount) DESC) AS r FROM sales GROUP BY region ORDER BY rank() OVER (ORDER BY sum(amount) DESC), region",
    # Qualified vs unqualified GROUP BY key, expression GROUP BY key, and positional GROUP BY.
    "SELECT s.region, rank() OVER (PARTITION BY region ORDER BY sum(s.amount) DESC) AS r FROM sales s GROUP BY s.region ORDER BY s.region",
    "SELECT coalesce(region, 'none') AS grp, rank() OVER (ORDER BY coalesce(region, 'none'), sum(amount)) AS r FROM sales GROUP BY coalesce(region, 'none') ORDER BY grp",
    "SELECT region AS grp, rank() OVER (ORDER BY sum(amount) DESC) AS r FROM sales GROUP BY 1 ORDER BY grp",
    # Ungrouped global aggregate triggered only by an aggregate inside OVER (...).
    "SELECT rank() OVER (ORDER BY sum(amount)) AS r FROM sales",
    "SELECT sum(amount) AS s, rank() OVER (ORDER BY sum(amount)) AS r FROM sales",
    "SELECT count(*) AS n, rank() OVER (ORDER BY count(*)) AS r FROM sales",
    # Scalar subquery inside OVER (...) and correlated EXISTS whose only aggregate sits inside OVER (...).
    "SELECT region, rank() OVER (ORDER BY (SELECT count(*) FROM sales s2 WHERE s2.region = s.region) + sum(amount), region) AS r FROM sales s GROUP BY region ORDER BY region",
    "SELECT id, rank() OVER (ORDER BY (SELECT max(amount) FROM sales) - amount, id) AS r FROM sales ORDER BY id",
    "SELECT id FROM sales o WHERE EXISTS (SELECT rank() OVER (ORDER BY sum(i.amount)) FROM sales i WHERE i.region = o.region AND i.amount > 100) ORDER BY id",
    "SELECT id FROM sales o WHERE EXISTS (SELECT sum(sum(i.amount)) OVER (ORDER BY sum(i.amount)) FROM sales i WHERE i.region = o.region) ORDER BY id",
]

OVER_AGGREGATES_OF_NOTHING = [
    "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS r FROM empty GROUP BY region ORDER BY region",
    "SELECT rank() OVER (ORDER BY sum(amount)) AS r FROM empty",
    "SELECT sum(amount) AS s, rank() OVER (ORDER BY sum(amount)) AS r FROM empty",
    "SELECT count(*) AS n, rank() OVER (ORDER BY count(*)) AS r FROM empty",
    "SELECT rank() OVER (ORDER BY count(DISTINCT amount)) AS r FROM empty",
]

OVER_AGGREGATES_REFUSED = {
    ("Invalid", "must appear in the GROUP BY"): [
        "SELECT region, rank() OVER (ORDER BY amount) FROM sales GROUP BY region",
        "SELECT region, rank() OVER (PARTITION BY amount) FROM sales GROUP BY region",
        "SELECT sum(amount), rank() OVER (ORDER BY amount) FROM sales",
        "SELECT region, count(*) FILTER (WHERE amount > 5) OVER () FROM sales GROUP BY region",
        "SELECT id FROM sales o WHERE EXISTS (SELECT rank() OVER (PARTITION BY i.id ORDER BY sum(i.amount)) FROM sales i WHERE i.region = o.region)",
    ],
    ("Invalid", "unknown column"): [
        "SELECT region, sum(amount) FROM sales GROUP BY region ORDER BY rank() OVER (ORDER BY amount)",
    ],
    ("Invalid", "aggregate function calls cannot contain window function calls"): [
        "SELECT sum(rank() OVER (ORDER BY amount)) FROM sales",
        "SELECT sum(rank() OVER (ORDER BY sum(amount))) FROM sales",
    ],
    ("Invalid", "window function is not allowed in FILTER"): [
        "SELECT count(*) FILTER (WHERE row_number() OVER (ORDER BY id) = 1) FROM sales",
    ],
    ("Invalid", "window function is not allowed in this clause"): [
        "SELECT rank() OVER (ORDER BY row_number() OVER (ORDER BY id)) FROM sales",
        "SELECT region FROM sales WHERE rank() OVER (ORDER BY sum(amount)) = 1 GROUP BY region",
        "SELECT region FROM sales GROUP BY region HAVING rank() OVER (ORDER BY sum(amount)) = 1",
    ],
    ("NotImplemented", "window function is not supported"): [
        "SELECT id, (SELECT rank() OVER (ORDER BY sum(i.amount * o.amount)) FROM sales i WHERE i.region = o.region) FROM sales o",
    ],
}

QUALIFY = [
    # Direct window predicate in QUALIFY (ties, NULLs, NULL partition key).
    "SELECT id, region FROM sales QUALIFY row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) = 1 ORDER BY id",
    # SELECT alias referencing a window function, alone and in a compound predicate.
    "SELECT id, region, row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) AS rn FROM sales QUALIFY rn = 1 ORDER BY id",
    "SELECT id, row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) AS rn FROM sales QUALIFY rn <= 2 AND amount IS NOT NULL ORDER BY id",
    # SELECT * must not leak hidden window columns computed for QUALIFY.
    "SELECT * FROM sales QUALIFY row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) = 1 ORDER BY id",
    # Non-window SELECT alias used in QUALIFY and inside QUALIFY's OVER (...).
    "SELECT id, amount * 2 AS dbl, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY dbl > 15 ORDER BY id",
    "SELECT id, amount * 2 AS dbl FROM sales QUALIFY row_number() OVER (ORDER BY dbl DESC, id) = 1",
    # Input columns take precedence over SELECT aliases of the same name.
    "SELECT id AS amount, amount AS real_amt, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY amount = 1 ORDER BY id",
    "SELECT id AS region, region AS orig, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY sales.region = 'a' ORDER BY id",
    # Three-valued logic: NULL from QUALIFY predicate drops the row.
    "SELECT id, amount FROM sales QUALIFY lag(amount) OVER (ORDER BY id) > 5 ORDER BY id",
    # Evaluation order with WHERE, GROUP BY, HAVING, DISTINCT, ORDER BY, and LIMIT/OFFSET.
    "SELECT id, amount FROM sales WHERE amount IS NOT NULL QUALIFY rank() OVER (ORDER BY amount DESC) <= 2 ORDER BY id",
    "SELECT region, sum(amount) AS s, row_number() OVER (ORDER BY region) AS rn FROM sales GROUP BY region HAVING sum(amount) > 10 QUALIFY rn <= 2 ORDER BY region",
    "SELECT region, sum(amount) AS s FROM sales GROUP BY region QUALIFY s > 15 AND row_number() OVER (ORDER BY region) <= 2 ORDER BY region",
    "SELECT count(*) AS c FROM sales QUALIFY count(*) = 6 AND row_number() OVER () = 1",
    "SELECT DISTINCT region FROM sales QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 2 ORDER BY region",
    "SELECT id, region, row_number() OVER (PARTITION BY region ORDER BY id) AS rn FROM sales QUALIFY rn = 1 ORDER BY rn, id DESC LIMIT 2 OFFSET 1",
    # SELECT without FROM.
    "SELECT 1 AS a QUALIFY row_number() OVER () = 1",
    "SELECT 1 AS a QUALIFY row_number() OVER () = 2",
    # Subqueries inside QUALIFY, and QUALIFY inside a scalar subquery / CTE / UNION ALL.
    "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = (SELECT min(id) FROM sales)",
    "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = 2 AND id IN (SELECT id FROM sales WHERE id >= 2)",
    "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY rn IN (SELECT id FROM sales WHERE id <= 2) ORDER BY id",
    "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = 2 AND EXISTS (SELECT 1 FROM sales s2 WHERE s2.id = sales.id)",
    "SELECT (SELECT count(*) FROM sales QUALIFY row_number() OVER () = 2) AS r",
    "WITH top_rows AS (SELECT id, region FROM sales QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 1) SELECT * FROM top_rows ORDER BY id",
    "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = 1 UNION ALL SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id DESC) = 1 ORDER BY id",
    # Empty input.
    "SELECT id, region FROM empty QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 1",
    "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM empty QUALIFY rn = 1",
    # QUALIFY filters before SELECT projection evaluates throwing scalar expressions.
    "SELECT id, 10 % x AS rem FROM zero_div QUALIFY row_number() OVER (ORDER BY id) > 1 ORDER BY id",
    # Window functions in ORDER BY evaluate before QUALIFY drops rows,
    # and satisfy QUALIFY's requirement for at least one window function.
    "SELECT id FROM ord_win QUALIFY id != 2 AND count(*) OVER () = 3 ORDER BY lag(x, 1, 15) OVER (ORDER BY id) DESC",
    "SELECT id FROM sales QUALIFY id > 3 ORDER BY row_number() OVER (ORDER BY id)",
    # QUALIFY combined with window over aggregate.
    "SELECT region, sum(amount) AS s FROM sales GROUP BY region HAVING sum(amount) > 10 QUALIFY rank() OVER (ORDER BY sum(amount) DESC) = 1",
    # Window deduplication must not collide across distinct ASTs (string literals or colon identifiers).
    "SELECT min(concat('a', 'b')) OVER () AS c1, min(concat('a::0:0:0:(),3::b')) OVER () AS c2 FROM (VALUES (1)) t(x)",
    'SELECT min(a."b:c") OVER () AS c1, min("a:b".c) OVER () AS c2 FROM (SELECT 10 AS "b:c") a, (SELECT 100 AS c) "a:b"',
    # Window and aggregate probes on the left-hand side of IN (subquery) in QUALIFY.
    "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) IN (SELECT 1) ORDER BY id",
    "SELECT region, CAST(sum(amount) AS BIGINT) AS s FROM sales GROUP BY region QUALIFY sum(amount) IN (SELECT 25) AND row_number() OVER (ORDER BY region) >= 1 ORDER BY region",
    "SELECT region, count(*) AS c FROM sales GROUP BY region QUALIFY c IN (SELECT 3) AND row_number() OVER (ORDER BY region) >= 1 ORDER BY region",
    # Enclosing struct_pack field label must not prevent identical window calls from sharing one binding.
    "SELECT id, row_number() OVER () AS rn, row_number() OVER (ORDER BY id DESC) AS d FROM (VALUES (1), (2)) t(id) QUALIFY struct_extract(struct_pack(a := row_number() OVER ()), 'a') = 1",
    # Window materialized for a SELECT IN-subquery probe must be reused by QUALIFY
    # even when another window reorders rows.
    "SELECT id, row_number() OVER () IN (SELECT 1) AS keep, row_number() OVER (ORDER BY id DESC) AS d FROM (VALUES (1), (2)) t(id) QUALIFY keep",
]

QUALIFY_REFUSED = {
    ("Invalid", "at least one window function"): [
        "SELECT id FROM sales QUALIFY id > 3",
    ],
    ("Invalid", "ambiguous alias"): [
        "SELECT id AS x, amount AS x, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY x = 1",
    ],
    ("Invalid", "window function is not allowed"): [
        "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY sum(rn) OVER () > 0",
    ],
    ("Invalid", "must appear in the GROUP BY"): [
        "SELECT region, sum(amount) AS s FROM sales GROUP BY region QUALIFY amount > 15 AND row_number() OVER (ORDER BY region) = 1",
        "SELECT region, sum(amount) AS amount, row_number() OVER (ORDER BY region) AS rn FROM sales GROUP BY region QUALIFY amount > 15",
        "SELECT region, sum(amount) FROM sales GROUP BY region QUALIFY amount IN (SELECT 10) AND row_number() OVER (ORDER BY region) = 1",
    ],
    ("NotImplemented", "QUALIFY"): [
        "SELECT id FROM sales o WHERE EXISTS (SELECT 1 FROM sales i WHERE i.region = o.region QUALIFY row_number() OVER (ORDER BY i.id) = 1)",
        "SELECT id FROM sales o WHERE EXISTS (SELECT row_number() OVER () AS rn QUALIFY o.id = 1)",
        # Outer columns take precedence over inner SELECT aliases in DuckDB QUALIFY,
        # so this subquery is genuinely correlated and must not return a local-alias result.
        "SELECT (SELECT row_number() OVER () AS rn QUALIFY rn = 1) AS r FROM (VALUES (99)) o(rn)",
        "SELECT id, (SELECT i.id FROM sales i WHERE i.region = o.region QUALIFY row_number() OVER (ORDER BY i.id) = 1) FROM sales o",
        "SELECT o.id FROM sales o WHERE (o.id, o.id) IN (SELECT i.id, i.id FROM sales i WHERE i.id = o.id QUALIFY row_number() OVER (ORDER BY i.id) > 1)",
        "SELECT o.id FROM sales o WHERE (o.id, o.id) NOT IN (SELECT i.id, i.id FROM sales i WHERE i.id = o.id QUALIFY row_number() OVER (ORDER BY i.id) > 1)",
        "SELECT o.id FROM sales o WHERE o.id > ANY (SELECT i.id - 1 FROM sales i WHERE i.id = o.id QUALIFY row_number() OVER (ORDER BY i.id) > 1)",
    ],
    ("NotImplemented", "subquery inside a window function is not supported with QUALIFY"): [
        # Subqueries inside a window function or its specification are rejected with QUALIFY.
        "SELECT id, lag(id + (SELECT 0)) OVER () AS p, row_number() OVER (ORDER BY id DESC) AS d FROM (VALUES (1), (2)) t(id) QUALIFY p IS NULL",
        "SELECT id, lag(id + (SELECT 0), 1, 0) OVER () AS p, row_number() OVER (ORDER BY id DESC) AS d FROM (VALUES (1), (2), (3)) t(id) QUALIFY p = 0",
        "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY (SELECT max(amount) FROM sales), id) = 1",
    ],
}

NAMED = [
    # Shared named window across multiple functions, ties, NULLs, and NULL partition key.
    "SELECT id, sum(amount) OVER w AS s, count(*) OVER w AS c, rank() OVER w AS r FROM sales WINDOW w AS (PARTITION BY region ORDER BY amount DESC NULLS FIRST, id) ORDER BY id",
    # Parenthesized reference and extending a named window with ORDER BY or PARTITION BY.
    "SELECT id, sum(amount) OVER (w) AS s, count(*) OVER (w ORDER BY id) AS c FROM sales WINDOW w AS (PARTITION BY region) ORDER BY id",
    "SELECT id, sum(amount) OVER (w PARTITION BY region) AS s FROM sales WINDOW w AS (ORDER BY id) ORDER BY id",
    # Empty base window extended with both PARTITION BY and ORDER BY.
    "SELECT id, sum(amount) OVER w AS total, count(*) OVER (w PARTITION BY region ORDER BY id) AS c FROM sales WINDOW w AS () ORDER BY id",
    # Chained inheritance across WINDOW definitions.
    "SELECT id, sum(amount) OVER w2 AS s, row_number() OVER w2 AS rn FROM sales WINDOW w1 AS (PARTITION BY region), w2 AS (w1 ORDER BY id) ORDER BY id",
    # Case-insensitive and quoted window names.
    "SELECT id, sum(amount) OVER W AS s FROM sales WINDOW w AS (ORDER BY id) ORDER BY id",
    'SELECT id, sum(amount) OVER "my win" AS s FROM sales WINDOW "my win" AS (ORDER BY id) ORDER BY id',
    # Combined with WHERE, GROUP BY, HAVING, DISTINCT, QUALIFY, and ORDER BY matching SELECT.
    "SELECT id, sum(amount) OVER w AS s FROM sales WHERE amount IS NOT NULL WINDOW w AS (PARTITION BY region ORDER BY id) ORDER BY id",
    "SELECT region, sum(amount) AS total, rank() OVER w AS r FROM sales GROUP BY region HAVING count(*) >= 1 WINDOW w AS (ORDER BY region DESC) ORDER BY region",
    "SELECT region, sum(amount) AS total, rank() OVER w AS r FROM sales GROUP BY region WINDOW w AS (ORDER BY sum(amount) DESC) ORDER BY region",
    "SELECT id FROM sales WINDOW w AS (PARTITION BY region ORDER BY id) QUALIFY row_number() OVER w = 1 ORDER BY id",
    "SELECT id, row_number() OVER w AS rn FROM sales WINDOW w AS (PARTITION BY region ORDER BY id) QUALIFY rn = 1 ORDER BY id",
    "SELECT DISTINCT count(*) OVER w AS c FROM sales WINDOW w AS (PARTITION BY region) ORDER BY c",
    "SELECT id, sum(amount) OVER w AS s FROM sales WINDOW w AS (ORDER BY id) ORDER BY sum(amount) OVER (ORDER BY id) DESC, id DESC",
    # Independent WINDOW scopes in CTEs, subqueries, and UNION ALL.
    "WITH cte AS (SELECT id, sum(amount) OVER w AS s FROM sales WINDOW w AS (PARTITION BY region ORDER BY id)) SELECT id, s FROM cte ORDER BY id",
    "SELECT id, sum(amount) OVER w AS s FROM sales WINDOW w AS (ORDER BY id) UNION ALL SELECT id, sum(amount) OVER w AS s FROM sales WINDOW w AS (ORDER BY id DESC) ORDER BY 1, 2",
    # Unused named window does not fail (matching DuckDB).
    "SELECT id FROM sales WINDOW w AS (ORDER BY nonexistent_col) ORDER BY id",
    # Valid ORDER BY inside correlated IN / NOT IN continues to work.
    "SELECT o.id FROM sales o WHERE o.id IN (SELECT i.id FROM sales i WHERE i.id = o.id ORDER BY i.id) ORDER BY o.id",
    "SELECT o.id FROM sales o WHERE o.id NOT IN (SELECT i.id FROM sales i WHERE i.id = o.id AND i.amount > 10 ORDER BY i.id) ORDER BY o.id",
    # Empty input.
    "SELECT id, sum(amount) OVER w AS s, count(*) OVER (w ORDER BY id) AS c FROM empty WINDOW w AS (PARTITION BY region)",
]

NAMED_REFUSED = {
    ("Invalid", "does not exist"): [
        "SELECT id, sum(amount) OVER missing_w FROM sales",
        "SELECT id, sum(amount) OVER (missing_w ORDER BY id) FROM sales",
        "SELECT id, sum(amount) OVER w1 FROM sales WINDOW w1 AS (w2 ORDER BY id), w2 AS (PARTITION BY region)",
        "SELECT id, sum(amount) OVER w1 FROM sales WINDOW w1 AS (w1)",
        "SELECT id, (SELECT sum(amount) OVER w FROM sales LIMIT 1) FROM sales WINDOW w AS (ORDER BY id)",
        "SELECT o.id FROM sales o WHERE EXISTS (SELECT row_number() OVER nope FROM sales i WHERE i.id = o.id)",
        "SELECT o.id FROM sales o WHERE EXISTS (SELECT 1 FROM sales i WHERE i.id = o.id ORDER BY row_number() OVER nope)",
        "SELECT o.id FROM sales o WHERE o.id IN (SELECT i.id FROM sales i WHERE i.id = o.id ORDER BY row_number() OVER nope)",
        "SELECT o.id FROM sales o WHERE o.id NOT IN (SELECT i.id FROM sales i WHERE i.id = o.id ORDER BY row_number() OVER nope)",
        "SELECT o.id FROM sales o WHERE o.id > ALL (SELECT i.id FROM sales i WHERE i.id = o.id ORDER BY row_number() OVER nope)",
        "SELECT o.id FROM sales o WHERE (o.id, o.id) IN (SELECT i.id, i.id FROM sales i WHERE i.id = o.id ORDER BY row_number() OVER nope)",
    ],
    ("Invalid", "already defined"): [
        "SELECT id, sum(amount) OVER w FROM sales WINDOW w AS (ORDER BY id), W AS (PARTITION BY region)",
    ],
    ("Invalid", "cannot override PARTITION BY"): [
        "SELECT id, sum(amount) OVER (w PARTITION BY amount) FROM sales WINDOW w AS (PARTITION BY region)",
    ],
    ("Invalid", "cannot override ORDER BY"): [
        "SELECT id, sum(amount) OVER (w ORDER BY amount) FROM sales WINDOW w AS (PARTITION BY region ORDER BY id)",
    ],
    ("Invalid", "expected window name"): [
        "SELECT id, sum(amount) OVER FROM sales",
    ],
    ("Invalid", "window functions are not allowed in window definitions"): [
        "SELECT sum(amount) OVER w FROM sales WINDOW w AS (ORDER BY rank() OVER w)",
        "SELECT sum(amount) OVER w1 FROM sales WINDOW w1 AS (PARTITION BY rank() OVER w2), w2 AS (ORDER BY rank() OVER w1)",
    ],
    ("NotImplemented", "WINDOW"): [
        "SELECT id FROM sales o WHERE EXISTS (SELECT row_number() OVER w FROM sales i WHERE i.region = o.region WINDOW w AS (ORDER BY i.id))",
        "SELECT id, (SELECT row_number() OVER w FROM sales i WHERE i.id = o.id WINDOW w AS (ORDER BY i.id)) FROM sales o",
        "SELECT o.id FROM sales o WHERE o.id > ALL (SELECT 10 FROM sales i WHERE i.id = o.id WINDOW w AS (ORDER BY count(*)) ORDER BY row_number() OVER w)",
        "SELECT o.id FROM sales o WHERE (o.id, 1) IN (SELECT 1, 1 FROM sales i WHERE i.id = o.id WINDOW w AS (ORDER BY count(*)) ORDER BY row_number() OVER w)",
        "SELECT o.id FROM sales o WHERE (o.id, 1) NOT IN (SELECT 1, 1 FROM sales i WHERE i.id = o.id WINDOW w AS (ORDER BY count(*)) ORDER BY row_number() OVER w)",
    ],
}

RANKS = [
    # Partitioned with ties, single-row partition ('b'), NULL partition key, NULL order key,
    # and ntile with fewer, equal, and more buckets than rows.
    "SELECT id, p, v, percent_rank() OVER (PARTITION BY p ORDER BY v) AS pr, cume_dist() OVER (PARTITION BY p ORDER BY v) AS cd, ntile(1) OVER (PARTITION BY p ORDER BY v, id) AS n1, ntile(2) OVER (PARTITION BY p ORDER BY v, id) AS n2, ntile(3) OVER (PARTITION BY p ORDER BY v, id) AS n3, ntile(10) OVER (PARTITION BY p ORDER BY v, id) AS n10 FROM sales ORDER BY id",
    # DESC NULLS FIRST across whole table.
    "SELECT id, percent_rank() OVER (ORDER BY v DESC NULLS FIRST) AS pr, cume_dist() OVER (ORDER BY v DESC NULLS FIRST) AS cd, ntile(3) OVER (ORDER BY v DESC NULLS FIRST, id) AS nt FROM sales ORDER BY id",
    # No ORDER BY: all rows are peers (percent_rank=0.0, cume_dist=1.0).
    "SELECT id, percent_rank() OVER (PARTITION BY p) AS pr, cume_dist() OVER (PARTITION BY p) AS cd, percent_rank() OVER () AS pr_all, cume_dist() OVER () AS cd_all FROM sales ORDER BY id",
    # Remainder distribution: 5 rows across 3 buckets -> [1, 1, 2, 2, 3].
    "SELECT id, ntile(3) OVER (ORDER BY id) AS nt, ntile(5) OVER (ORDER BY id) AS n5, ntile(1000000000000000000) OVER (ORDER BY id) AS n_huge FROM five ORDER BY id",
    # Single-row input: percent_rank=0.0, cume_dist=1.0, ntile=1.
    "SELECT id, percent_rank() OVER (ORDER BY v) AS pr, cume_dist() OVER (ORDER BY v) AS cd, ntile(3) OVER (ORDER BY v) AS nt FROM one",
    # Empty input.
    "SELECT id, percent_rank() OVER (PARTITION BY p ORDER BY v) AS pr, cume_dist() OVER (PARTITION BY p ORDER BY v) AS cd, ntile(3) OVER (PARTITION BY p ORDER BY v) AS nt FROM empty",
    # Dynamic per-row bucket counts, NULL bucket counts, and narrow integer / quoted string args.
    "SELECT id, ntile(n) OVER (ORDER BY id) AS nt, ntile(n_null) OVER (ORDER BY id) AS nt_null, ntile(NULL) OVER (ORDER BY id) AS nt_lit_null, ntile(CAST(2 AS TINYINT)) OVER (ORDER BY id) AS nt_i8, ntile(CAST(2 AS UINTEGER)) OVER (ORDER BY id) AS nt_u32, ntile('2') OVER (ORDER BY id) AS nt_str FROM dyn ORDER BY id",
    # Used in ORDER BY, DISTINCT, GROUP BY, named WINDOW, and QUALIFY.
    "SELECT DISTINCT percent_rank() OVER (ORDER BY v) AS pr, cume_dist() OVER (ORDER BY v) AS cd FROM sales ORDER BY pr, cd",
    "SELECT id FROM sales ORDER BY percent_rank() OVER (ORDER BY v DESC), id",
    "SELECT p, percent_rank() OVER (ORDER BY p) AS pr, cume_dist() OVER (ORDER BY p) AS cd, ntile(2) OVER (ORDER BY p) AS nt FROM sales GROUP BY p ORDER BY p",
    "SELECT id, percent_rank() OVER w AS pr, cume_dist() OVER w AS cd, ntile(2) OVER (w ORDER BY id) AS nt FROM sales WINDOW w AS (PARTITION BY p) QUALIFY nt = 1 ORDER BY id",
    "SELECT p, CAST(sum(v) AS BIGINT) AS s, percent_rank() OVER (ORDER BY sum(v) DESC NULLS LAST) AS pr FROM sales GROUP BY p QUALIFY cume_dist() OVER (ORDER BY sum(v) DESC NULLS LAST) <= 0.7 ORDER BY p",
    # Combined with subqueries inside QUALIFY, both directly and through SELECT aliases.
    "SELECT id FROM sales QUALIFY percent_rank() OVER (ORDER BY id) >= (SELECT 0.5) ORDER BY id",
    "SELECT id, percent_rank() OVER (ORDER BY id) AS pr FROM sales QUALIFY pr >= (SELECT 0.5) ORDER BY id",
    "SELECT id FROM sales QUALIFY cume_dist() OVER (ORDER BY id) <= (SELECT 0.5) ORDER BY id",
    "SELECT id, cume_dist() OVER (ORDER BY id) AS cd FROM sales QUALIFY cd <= (SELECT 0.5) ORDER BY id",
    "SELECT id FROM sales QUALIFY ntile(3) OVER (ORDER BY id) = (SELECT 2) ORDER BY id",
    "SELECT id, ntile(3) OVER (ORDER BY id) AS nt FROM sales QUALIFY nt IN (SELECT 1 UNION ALL SELECT 3) ORDER BY id",
    # Left of IN (SELECT ...) in SELECT and ORDER BY (compound lowered window probes).
    "SELECT id, percent_rank() OVER (ORDER BY id) IN (SELECT 0.0) AS ok FROM five ORDER BY id",
    "SELECT id, cume_dist() OVER (ORDER BY id) IN (SELECT 1.0) AS ok FROM five ORDER BY id",
    "SELECT id, ntile(2) OVER (ORDER BY id) IN (SELECT 1) AS ok FROM five ORDER BY id",
    "SELECT id FROM five ORDER BY ntile(2) OVER (ORDER BY id) IN (SELECT 2) DESC, id",
]

RANKS_REFUSED = {
    ("Invalid", "requires an OVER"): [
        "SELECT percent_rank() FROM sales",
        "SELECT cume_dist() FROM sales",
        "SELECT ntile(2) FROM sales",
    ],
    ("Invalid", "takes no arguments"): [
        "SELECT percent_rank(1) OVER (ORDER BY id) FROM sales",
        "SELECT cume_dist(1) OVER (ORDER BY id) FROM sales",
    ],
    ("Invalid", "requires 1 argument"): [
        "SELECT ntile() OVER (ORDER BY id) FROM sales",
        "SELECT ntile(1, 2) OVER (ORDER BY id) FROM sales",
    ],
    ("Type", "integer"): [
        "SELECT ntile(2.5) OVER (ORDER BY id) FROM sales",
        "SELECT ntile(CAST(2 AS DOUBLE)) OVER (ORDER BY id) FROM sales",
        "SELECT ntile(CAST(2 AS UINT64)) OVER (ORDER BY id) FROM sales",
        "SELECT ntile(CAST('2' AS VARCHAR)) OVER (ORDER BY id) FROM sales",
        "SELECT ntile(TRUE) OVER (ORDER BY id) FROM sales",
    ],
    ("Invalid", "ntile argument must be greater than zero"): [
        "SELECT ntile(0) OVER (ORDER BY id) FROM one",
        "SELECT ntile(-1) OVER (ORDER BY id) FROM one",
        "SELECT ntile(-9223372036854775808) OVER (ORDER BY id) FROM one",
        "SELECT id, CASE WHEN id > 100 THEN ntile(0) OVER (ORDER BY id) END FROM one",
        "SELECT ntile(0) OVER (ORDER BY id) FROM empty",
    ],
    ("Invalid", "division by zero"): [
        "SELECT ntile(n_zero) OVER (ORDER BY id) FROM dyn",
        "SELECT ntile(n_neg) OVER (ORDER BY id) FROM dyn",
    ],
}


def tables(file, sales):
    file.table("sales", EIGHT, sales)
    file.statement("CREATE TABLE empty AS SELECT * FROM sales WHERE false")


def refuse(file, cases):
    for (kind, message), statements in cases.items():
        file.refused(kind, message, *statements)


def over_aggregates(file):
    tables(file, SALES)
    for sql in OVER_AGGREGATES + OVER_AGGREGATES_OF_NOTHING:
        file.query(sql)
    refuse(file, OVER_AGGREGATES_REFUSED)


def qualify(file):
    tables(file, SIX)
    file.table("zero_div", {"id": "BIGINT", "x": "BIGINT"}, [(1, 0), (2, 2), (3, 4)])
    file.table("ord_win", {"id": "BIGINT", "x": "BIGINT"}, [(1, 10), (2, 20), (3, 5)])
    for sql in QUALIFY:
        file.query(sql, whole="int64")
    # Any row of a region can be its first one.
    file.query("SELECT region, rn FROM (SELECT region, row_number() OVER (PARTITION BY region) AS rn FROM sales QUALIFY rn = 1) AS q")
    refuse(file, QUALIFY_REFUSED)


def names(file):
    tables(file, SIX)
    for sql in NAMED:
        file.query(sql)
    # A column without a name has that of its text, and not of the window behind the name.
    file.query("SELECT id, sum(id) OVER w FROM sales WINDOW w AS (ORDER BY id) ORDER BY id", ["id int64", "sum(id) OVER w int64"], [(i, i * (i + 1) // 2) for i in range(1, 7)])
    # As in PostgreSQL. DuckDB does not know the name in ORDER BY.
    file.query("SELECT id FROM sales WINDOW w AS (ORDER BY id) ORDER BY row_number() OVER w DESC", ["id int64"], [(i,) for i in range(6, 0, -1)])
    refuse(file, NAMED_REFUSED)


def ranks(file):
    file.table("sales", {"id": "BIGINT", "p": "VARCHAR", "v": "BIGINT"}, [
        (1, "a", 10), (2, "a", 10), (3, "a", 20), (4, "a", None), (5, "b", 5), (6, None, 1), (7, None, 1), (8, None, 2)])
    file.table("five", {"id": "BIGINT"}, [(i,) for i in range(1, 6)])
    file.table("one", {"id": "BIGINT", "v": "BIGINT"}, [(1, 42)])
    file.statement("CREATE TABLE empty AS SELECT * FROM sales WHERE false")
    file.table("dyn", dict.fromkeys(["id", "n", "n_null", "n_zero", "n_neg"], "BIGINT"), [(1, 2, 2, 2, 2), (2, 3, None, 0, -5), (3, 1, 2, 2, 2), (4, 2, 2, 2, 2)])
    for sql in RANKS:
        file.query(sql)
    file.query("SELECT count(*) AS n, min(nt) AS lo, max(nt) AS hi FROM (SELECT ntile(2) OVER (PARTITION BY p) AS nt FROM sales QUALIFY nt = 1) AS q")
    # Fewer rows than buckets, as many, and every remainder of a division.
    for rows in range(1, 14):
        file.query(f"SELECT range AS id, {', '.join(f'ntile({k}) OVER (ORDER BY range) AS b{k}' for k in range(1, 16))} FROM range({rows}) ORDER BY id")
    refuse(file, RANKS_REFUSED)


# Windows of one statement share a sort if one order does for all, and the total of all rows needs none. The answers have to stay the same.
CALLS = ["sum(v)", "avg(v)", "min(p)", "max(v)", "count(*)", "count(v)", "count(DISTINCT v)", "sum(d)", "rank()", "dense_rank()", "row_number()", "lag(v)", "lead(d, 2, 0.5)",
         "first_value(id)", "last_value(id)", "ntile(3)", "percent_rank()", "cume_dist()", "sum(v) FILTER (WHERE id > 3)"]
ORDERED = ["PARTITION BY p ORDER BY v, id", "PARTITION BY p ORDER BY v DESC, id", "PARTITION BY p ORDER BY v NULLS FIRST, id", "PARTITION BY p ORDER BY id", "ORDER BY v, id",
           "ORDER BY id", "PARTITION BY id % 3 ORDER BY abs(v), id"]
FRAMES = ["", "", "", " ROWS 1 PRECEDING", " ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", " GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
          " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW"]
TOTALS = ["PARTITION BY p", "", "PARTITION BY p ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"]


def together(file):
    file.table("t", {"id": "BIGINT", "p": "VARCHAR", "v": "BIGINT", "d": "DOUBLE"}, [
        (0, "a", 5, 0.5), (1, "a", 3, 0.25), (2, "b", None, 0.75), (3, "a", 3, 1.25), (4, None, 8, 1.5), (5, "b", 1, 2.5), (6, "c", 7, 3.5), (7, "a", None, 4.25),
        (8, "b", 2, 0.5), (9, None, 2, 5.0), (10, "a", 9, 0.125), (11, "b", 1, 1.0)])
    pick = file.random.choice
    for _ in range(150):
        windows = [f"{pick(CALLS)} OVER ({pick(ORDERED)}{pick(FRAMES)})" for _ in range(pick([1, 2, 3]))]
        # A total does not depend on the order of its rows, so only these functions have one.
        windows += [f"{pick(CALLS[:8])} OVER ({pick(TOTALS)})" for _ in range(pick([0, 1, 2]))]
        file.random.shuffle(windows)
        keep = pick(["", "", f" QUALIFY row_number() OVER ({pick(ORDERED)}) < 9"])
        file.query(f"SELECT id, {', '.join(f'{window} AS c{n}' for n, window in enumerate(windows))} FROM t{keep} ORDER BY id")


def no_columns(file):
    """The table has rows for the window, and no column that it reads."""
    file.table("t", {"v": "BIGINT"}, [(5,), (5,), (7,)])
    for calls, some in itertools.product([["rank()"], ["dense_rank()"], ["row_number()"], ["count(*)"], ["rank()", "row_number()"], ["row_number()", "dense_rank()"]], ["", " WHERE false"]):
        file.query(f"SELECT {', '.join(f'{call} OVER () AS c{n}' for n, call in enumerate(calls))} FROM t{some}")


def fields(file):
    """Two windows that differ only in the case of a field's name. Each order is true for one row or for none."""
    is_a = "typeof(NULL::STRUCT({} INT)) = 'STRUCT(a INTEGER)' AND i = 2"
    for (key, group), names, second in itertools.product([("1", "i"), ("(SELECT 1)", "n, i")], ["aA", "Aa"], ["rank", "dense_rank"]):
        first, last = (f"{function}() OVER (ORDER BY n, {is_a.format(name)})" for function, name in zip(("rank", second), names))
        file.query(f"SELECT {key} AS n, i, {first} AS x, {last} AS y FROM (VALUES (1), (2)) t(i) GROUP BY {group} ORDER BY i", whole="int64")


FILES = {"over_aggregates": over_aggregates, "qualify": qualify, "names": names, "ranks": ranks, "together": together, "no_columns": no_columns, "fields": fields}

WITH steps AS (
  SELECT sym, size, price - lag(price) OVER (PARTITION BY sym ORDER BY ts) AS change
  FROM trades
)
SELECT sym,
       coalesce(bool_or(size >= 300), false) AS large,
       coalesce(bool_and(change > 0), true) AS rises,
       bool_and(coalesce(change > 0, false)) AS sure
FROM steps
GROUP BY sym
ORDER BY sym

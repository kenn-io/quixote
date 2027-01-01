WITH bars AS (
  SELECT
    sym,
    time_bucket(INTERVAL 5 MINUTE, ts)
      AS start,
    max(price) AS high
  FROM trades
  GROUP BY sym, start
)
SELECT t.sym, t.ts, t.price, b.high
FROM trades t
LEFT JOIN bars b
  ON b.sym = t.sym AND b.start <= t.ts
QUALIFY row_number() OVER (
  PARTITION BY t.sym, t.ts
  ORDER BY b.start DESC
) = 1
ORDER BY t.ts;

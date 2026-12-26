WITH items AS (SELECT *, row_number() OVER () AS item FROM news)
SELECT any_value(n.sym) AS sym, any_value(n.ts) AS ts, any_value(n.id) AS id,
  coalesce(sum(size) FILTER (t.ts < n.ts), 0) AS volume_before,
  sum(price * size) FILTER (t.ts < n.ts) / sum(size) FILTER (t.ts < n.ts) AS vwap_before,
  coalesce(sum(size) FILTER (t.ts >= n.ts), 0) AS volume_after,
  sum(price * size) FILTER (t.ts >= n.ts) / sum(size) FILTER (t.ts >= n.ts) AS vwap_after
FROM items n LEFT JOIN trades t
  ON t.sym = n.sym AND t.ts >= n.ts - INTERVAL 5 MINUTES AND t.ts < n.ts + INTERVAL 5 MINUTES
GROUP BY item
ORDER BY sym, ts

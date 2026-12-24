-- RANGE ... CURRENT ROW would also take later trades of the same time.
SELECT t.sym, t.ts, t.price,
  sum(r.price * r.size) / sum(r.size) AS vwap,
  (t.price - sum(r.price * r.size) / sum(r.size)) / stddev(r.price) AS distance
FROM trades t JOIN trades r
  ON r.sym = t.sym AND r.ts > t.ts - INTERVAL 10 MINUTES
  AND (r.ts < t.ts OR r.ts = t.ts AND r.row <= t.row)
GROUP BY t.sym, t.ts, t.price, t.row

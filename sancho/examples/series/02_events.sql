WITH before AS (
  SELECT n.id, sum(size) AS volume, sum(price * size) / sum(size) AS vwap
  FROM news n JOIN trades t ON t.sym = n.sym
   AND t.ts >= n.ts - INTERVAL 5 MINUTES AND t.ts < n.ts
  GROUP BY n.id),
after AS (
  SELECT n.id, sum(size) AS volume, sum(price * size) / sum(size) AS vwap
  FROM news n JOIN trades t ON t.sym = n.sym
   AND t.ts >= n.ts AND t.ts < n.ts + INTERVAL 5 MINUTES
  GROUP BY n.id)
SELECT n.sym, n.ts, n.id,
  coalesce(b.volume, 0) AS volume_before, b.vwap AS vwap_before,
  coalesce(a.volume, 0) AS volume_after, a.vwap AS vwap_after,
  coalesce(a.volume, 0) / coalesce(b.volume, 0) AS volume_ratio
FROM news n LEFT JOIN before b USING (id) LEFT JOIN after a USING (id)

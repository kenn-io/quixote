WITH matched AS (
  SELECT t.sym, t.size, t.price, CASE WHEN q.ts >= t.ts - INTERVAL 1 MINUTE THEN (q.bid + q.ask) / 2 END AS mid
  FROM trades t ASOF LEFT JOIN quotes q ON t.sym = q.sym AND t.ts >= q.ts
  WHERE (t.ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (t.ts AT TIME ZONE 'America/New_York')::TIME < '16:00'),
fills AS (SELECT sym, size, 2 * abs(price - mid) / mid * 10000 AS paid FROM matched)
SELECT sym, count(paid) AS fills, sum(paid * size) / sum(size) FILTER (paid IS NOT NULL) AS paid
FROM fills
GROUP BY sym
ORDER BY fills DESC, sym

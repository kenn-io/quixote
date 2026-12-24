WITH large AS (
  SELECT sym, ts, row_number() OVER () AS id FROM trades
  WHERE size >= 10000 AND (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'),
moments AS (SELECT id, sym, step, ts + step AS at FROM large, (VALUES (INTERVAL 0 SECOND), (INTERVAL 1 SECOND), (INTERVAL 1 MINUTE), (INTERVAL 10 MINUTE)) s(step)),
middles AS (
  SELECT m.id, m.sym, m.step, (q.bid + q.ask) / 2 AS mid
  FROM moments m ASOF LEFT JOIN quotes q ON m.sym = q.sym AND m.at >= q.ts),
wide AS (
  SELECT id, sym, max(mid) FILTER (step = INTERVAL 0 SECOND) AS now, max(mid) FILTER (step = INTERVAL 1 SECOND) AS a,
    max(mid) FILTER (step = INTERVAL 1 MINUTE) AS b, max(mid) FILTER (step = INTERVAL 10 MINUTE) AS c
  FROM middles GROUP BY id, sym)
SELECT sym, count(*) AS large_trades, avg((a / now - 1) * 10000) AS second, avg((b / now - 1) * 10000) AS minute, avg((c / now - 1) * 10000) AS minutes
FROM wide GROUP BY sym ORDER BY sym

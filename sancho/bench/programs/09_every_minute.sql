WITH days AS (SELECT DISTINCT sym, (ts AT TIME ZONE 'America/New_York')::DATE AS day FROM trades),
minutes AS (
  SELECT sym, unnest(generate_series((day + TIME '09:30') AT TIME ZONE 'America/New_York', (day + TIME '15:59') AT TIME ZONE 'America/New_York', INTERVAL 1 MINUTE)) AS minute
  FROM days)
SELECT m.sym, m.minute, t.price
FROM minutes m ASOF LEFT JOIN trades t ON m.sym = t.sym AND m.minute >= t.ts
ORDER BY m.sym, m.minute

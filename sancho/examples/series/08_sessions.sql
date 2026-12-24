WITH marked AS (
  SELECT *, coalesce(ts - lag(ts) OVER w > INTERVAL 30 MINUTES, true) AS fresh
  FROM clicks WINDOW w AS (PARTITION BY "user" ORDER BY ts, row)),
numbered AS (
  SELECT *, sum(fresh::INT) OVER (PARTITION BY "user" ORDER BY ts, row) AS session
  FROM marked)
SELECT "user", min(ts) AS start, max(ts) AS "end", count(*) AS clicks,
  arg_min(page, (ts, row)) AS first_page, arg_max(page, (ts, row)) AS last_page,
  max(ts) - min(ts) AS duration
FROM numbered GROUP BY "user", session

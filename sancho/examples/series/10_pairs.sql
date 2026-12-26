WITH returns AS (
  SELECT sym, date,
    close / lag(close) OVER (PARTITION BY sym ORDER BY date) - 1 AS ret
  FROM daily WHERE sym IN (SELECT sym FROM universe))
SELECT a.sym AS "left", b.sym AS "right", date,
  CASE WHEN count(*) OVER w = 60
       THEN corr(a.ret, b.ret) OVER w END AS correlation
FROM returns a JOIN returns b USING (date)
WHERE a.sym < b.sym AND a.ret IS NOT NULL AND b.ret IS NOT NULL
WINDOW w AS (PARTITION BY a.sym, b.sym ORDER BY date
             ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)

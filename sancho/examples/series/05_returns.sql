SELECT sym, date,
  ln(close / lag(close) OVER w) AS log_1d,
  close / lag(close, 5) OVER w - 1 AS ret_5d,
  lag(close) OVER w / lag(close, 2) OVER w - 1 AS ret_lag,
  lead(close) OVER w / close - 1 AS ret_next
FROM daily
WINDOW w AS (PARTITION BY sym ORDER BY date)

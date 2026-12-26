WITH momentum AS (
  SELECT sym, date,
    close / lag(close, 20) OVER (PARTITION BY sym ORDER BY date) - 1 AS gain
  FROM daily),
placed AS (
  SELECT *, row_number() OVER (PARTITION BY date ORDER BY gain, sym) AS place,
    count(*) OVER (PARTITION BY date) AS ranked,
    count(*) OVER (PARTITION BY date) // 10 AS side
  FROM momentum WHERE gain IS NOT NULL)
SELECT sym, date, gain,
  CASE WHEN place > ranked - side THEN 1 / side
       WHEN place <= side THEN -1 / side ELSE 0 END AS weight
FROM placed

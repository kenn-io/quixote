-- DuckDB has no such function. With a recursive macro or a self-join:
WITH d AS (
  SELECT *, row_number() OVER (PARTITION BY sym ORDER BY date) AS i
  FROM daily),
lines AS (
  SELECT a.sym, a.date, a.i,
    sum(b.close * pow(11/13, a.i - b.i)) / sum(pow(11/13, a.i - b.i))
  - sum(b.close * pow(25/27, a.i - b.i)) / sum(pow(25/27, a.i - b.i)) AS line
  FROM d a JOIN d b ON a.sym = b.sym AND b.i <= a.i
  GROUP BY ALL)
SELECT a.sym, a.date, any_value(a.line) AS line,
  sum(b.line * pow(8/10, a.i - b.i)) / sum(pow(8/10, a.i - b.i)) AS signal
FROM lines a JOIN lines b ON a.sym = b.sym AND b.i <= a.i
GROUP BY a.sym, a.date

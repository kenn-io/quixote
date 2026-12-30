SELECT
  id,
  day,
  amount,
  sum(amount) OVER (
    ORDER BY day
    ROWS UNBOUNDED PRECEDING
  ) AS running,
  lag(amount) OVER (ORDER BY day) AS prev,
  avg(amount) OVER (
    ORDER BY day
    ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
  ) AS avg_2
FROM orders
ORDER BY day;

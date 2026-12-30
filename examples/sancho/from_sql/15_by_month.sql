SELECT
  date_trunc('month', day)::DATE AS month,
  sum(amount) AS total
FROM orders
GROUP BY 1
ORDER BY 1;

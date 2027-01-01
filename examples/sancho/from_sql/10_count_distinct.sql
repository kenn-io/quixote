SELECT
  status,
  count(DISTINCT customer) AS customers
FROM orders
GROUP BY status
ORDER BY status;

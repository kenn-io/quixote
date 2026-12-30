SELECT
  customer,
  count(*) AS n,
  sum(amount) AS total
FROM orders
GROUP BY customer
HAVING sum(amount) > 10
ORDER BY total DESC
LIMIT 2;

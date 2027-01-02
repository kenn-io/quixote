SELECT
  o.id,
  o.amount,
  c.name
FROM orders o
JOIN customers c
  ON c.id = o.customer
ORDER BY o.id;

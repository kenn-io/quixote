SELECT
  id,
  name,
  coalesce(
    (SELECT sum(amount)
     FROM orders o
     WHERE o.customer = c.id),
    0
  ) AS spent,
  (SELECT max(amount)
   FROM orders o
   WHERE o.customer = c.id) AS biggest
FROM customers c
ORDER BY id;

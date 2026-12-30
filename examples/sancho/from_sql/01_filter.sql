SELECT
  id,
  day,
  round(amount * 1.19, 2) AS gross
FROM orders
WHERE status = 'paid'
  AND amount BETWEEN 10 AND 60
ORDER BY id;

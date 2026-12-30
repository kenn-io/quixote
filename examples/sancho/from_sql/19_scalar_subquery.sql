SELECT id, amount
FROM orders
WHERE amount > (
  SELECT avg(amount)
  FROM orders
  WHERE status = 'paid')
ORDER BY id;

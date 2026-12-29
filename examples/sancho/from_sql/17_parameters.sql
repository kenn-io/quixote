SELECT id, amount
FROM orders
WHERE status = ?
  AND amount >= ?
ORDER BY id;

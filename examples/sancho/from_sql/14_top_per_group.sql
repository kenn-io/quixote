SELECT id, status, amount
FROM orders
QUALIFY row_number() OVER (
  PARTITION BY status
  ORDER BY amount DESC, id
) = 1
ORDER BY amount DESC, id;

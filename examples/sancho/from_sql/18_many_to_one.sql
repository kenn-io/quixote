SELECT
  i.product,
  i.qty,
  o.day
FROM items i
LEFT JOIN orders o
  ON o.id = i.order_id;

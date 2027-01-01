SELECT
  id,
  round(
    amount / sum(amount) OVER (), 3
  ) AS share
FROM orders
ORDER BY id;

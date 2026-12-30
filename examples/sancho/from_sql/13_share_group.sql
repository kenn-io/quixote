SELECT
  id,
  status,
  round(
    amount / sum(amount) OVER (
      PARTITION BY status), 3
  ) AS share
FROM orders
ORDER BY id;

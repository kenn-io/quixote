SELECT status,
       sum(amount) AS total,
       round(sum(amount) / sum(sum(amount)) OVER (), 3) AS share
FROM orders
GROUP BY status
ORDER BY status

WITH with_country AS (
  SELECT
    c.country,
    o.amount
  FROM orders o
  LEFT JOIN customers c
    ON c.id = o.customer
)
SELECT
  country,
  sum(amount) AS total
FROM with_country
GROUP BY country
ORDER BY country NULLS LAST;

SELECT
  id,
  CASE
    WHEN id > 2 THEN 'later'
    ELSE 'early'
  END AS cohort,
  coalesce(country, 'unknown') AS country
FROM customers
WHERE name LIKE '%n%'
  OR id IN (2, 4)
ORDER BY id;

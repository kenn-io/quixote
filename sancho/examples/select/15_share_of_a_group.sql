SELECT id, salary / sum(salary) OVER (PARTITION BY dept) AS share, CASE WHEN salary IS NOT NULL THEN rank() OVER (PARTITION BY dept ORDER BY salary NULLS LAST) END AS place FROM staff

SELECT CASE WHEN grouping(dept) = 0 THEN 'dept' ELSE 'all' END AS level, dept, coalesce(sum(salary), 0) AS paid FROM staff GROUP BY GROUPING SETS ((dept), ())

SELECT coalesce(a.dept, b.dept) AS dept, coalesce(people, 0) AS people, coalesce(sold, 0) AS sold
FROM (SELECT dept, count(*) AS people FROM staff GROUP BY dept) a FULL JOIN (SELECT dept, sum(amount) AS sold FROM sales GROUP BY dept) b ON a.dept = b.dept
WHERE a.dept IS NOT NULL OR b.dept IS NOT NULL

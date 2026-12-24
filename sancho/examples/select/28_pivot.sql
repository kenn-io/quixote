SELECT city, coalesce(sum(salary) FILTER (dept = 'a'), 0) AS a, coalesce(sum(salary) FILTER (dept = 'b'), 0) AS b FROM staff GROUP BY city

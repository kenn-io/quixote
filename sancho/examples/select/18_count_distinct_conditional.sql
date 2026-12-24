SELECT dept, count(DISTINCT city) AS cities, count(*) FILTER (salary > 60) AS rich, coalesce(sum(salary) FILTER (salary <= 60), 0) AS poor FROM staff GROUP BY dept

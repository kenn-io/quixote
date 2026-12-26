SELECT dept, count(*) AS people, sum(salary) AS paid FROM staff GROUP BY dept HAVING count(*) > 2 AND sum(salary) > 100

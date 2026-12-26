SELECT id, salary - (SELECT avg(salary) FROM staff) AS over FROM staff WHERE salary > (SELECT avg(salary) FROM staff)

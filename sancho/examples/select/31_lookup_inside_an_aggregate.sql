SELECT city, coalesce(sum(budget), 0) AS budget, count(budget) AS known FROM staff LEFT JOIN depts ON staff.dept = depts.dept GROUP BY city

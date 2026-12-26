SELECT city, coalesce(bool_or(salary > 60), false) AS some_rich, coalesce(bool_and(salary > 60), true) AS all_rich FROM staff GROUP BY city

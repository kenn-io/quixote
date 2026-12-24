SELECT id, dept, salary FROM staff QUALIFY row_number() OVER (PARTITION BY dept ORDER BY salary DESC NULLS LAST, id) <= 2

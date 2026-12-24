SELECT name, salary FROM staff WHERE salary > 40 AND dept IN ('a','b') ORDER BY salary DESC NULLS LAST, name NULLS LAST, id LIMIT 7

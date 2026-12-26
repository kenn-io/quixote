SELECT id, others FROM (SELECT id, salary, (SELECT avg(salary) FROM staff b WHERE b.city = a.city AND b.id <> a.id) AS others FROM staff a) WHERE salary > others

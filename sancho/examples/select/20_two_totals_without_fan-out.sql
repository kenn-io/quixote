SELECT dept, (SELECT count(*) FROM staff s WHERE s.dept = d.dept) AS people, (SELECT coalesce(sum(amount), 0) FROM sales x WHERE x.dept = d.dept) AS amount FROM depts d

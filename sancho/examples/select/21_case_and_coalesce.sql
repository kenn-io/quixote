SELECT id, CASE WHEN salary >= 70 THEN 'high' WHEN salary < 40 THEN 'low' ELSE 'mid' END AS level, coalesce(city, 'nowhere') AS town FROM staff

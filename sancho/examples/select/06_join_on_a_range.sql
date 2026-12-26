SELECT s.id, g.grade, s.name FROM staff s JOIN grades g ON s.salary >= g.low AND s.salary < g.high

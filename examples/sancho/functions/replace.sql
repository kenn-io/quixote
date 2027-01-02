SELECT sym,
       replace(name, '-', ' ') AS plain
FROM stocks
ORDER BY sym

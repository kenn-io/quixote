SELECT sym,
       left(sector, 4) AS head,
       right(name, 4) AS tail
FROM stocks
ORDER BY sym

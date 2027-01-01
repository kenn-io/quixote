SELECT sym,
       lower(name) AS lo,
       upper(sector) AS hi
FROM stocks
ORDER BY sym

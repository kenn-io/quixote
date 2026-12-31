SELECT sym,
       substr(name, 2, 4) AS part
FROM stocks
ORDER BY sym

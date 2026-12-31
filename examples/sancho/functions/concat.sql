SELECT sym,
       sym || ': ' || name AS label
FROM stocks
ORDER BY sym

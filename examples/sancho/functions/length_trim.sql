SELECT sym,
       length(name) AS n,
       trim('  ' || sym || '  ') AS clean
FROM stocks
ORDER BY sym

SELECT sym,
       min(price) AS low,
       max(price) AS high
FROM trades
GROUP BY sym
ORDER BY sym

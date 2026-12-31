SELECT sym,
       round(corr(price, size), 3) AS moves
FROM trades
GROUP BY sym
ORDER BY sym

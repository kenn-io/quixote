SELECT sym,
       round(avg(price), 2) AS avg_price
FROM trades
GROUP BY sym
ORDER BY sym

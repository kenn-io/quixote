SELECT sym,
       median(price) AS middle,
       quantile_cont(size, 0.9) AS p90
FROM trades
GROUP BY sym
ORDER BY sym

SELECT sym,
       round(stddev_samp(price), 3) AS spread
FROM trades
GROUP BY sym
ORDER BY sym

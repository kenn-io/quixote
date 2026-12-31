SELECT sym,
       count(*) AS all_trades,
       count(*) FILTER (WHERE size >= 200) AS large
FROM trades
GROUP BY sym
ORDER BY sym

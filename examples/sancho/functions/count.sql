SELECT sym,
       count(*) AS all_trades,
       count(*) FILTER (WHERE size >= 200) AS large,
       count(DISTINCT price) AS prices
FROM trades
GROUP BY sym
ORDER BY sym

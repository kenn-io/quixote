SELECT sym,
       first(price ORDER BY ts) FILTER (WHERE price IS NOT NULL) AS open,
       first(price ORDER BY ts) FILTER (WHERE size >= 200 AND price IS NOT NULL) AS first_large
FROM trades
GROUP BY sym
ORDER BY sym

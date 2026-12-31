SELECT sym,
       last(price ORDER BY ts) FILTER (WHERE price IS NOT NULL) AS close,
       last(price ORDER BY ts) FILTER (WHERE size >= 200 AND price IS NOT NULL) AS last_large
FROM trades
GROUP BY sym
ORDER BY sym

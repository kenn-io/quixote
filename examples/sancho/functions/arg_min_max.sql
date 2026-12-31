SELECT sym,
       arg_max(price, size ORDER BY ts) AS price_at_largest,
       arg_min(size, price ORDER BY ts) AS size_at_lowest
FROM trades
GROUP BY sym
ORDER BY sym

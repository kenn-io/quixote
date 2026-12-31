SELECT sym,
       coalesce(sum(size), 0) AS shares,
       coalesce(sum(size) FILTER (WHERE size >= 200), 0) AS large_shares
FROM trades
GROUP BY sym
ORDER BY sym

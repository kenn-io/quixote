SELECT sym,
       ts,
       least(bid, 180.5) AS lo,
       greatest(ask, 180.75) AS hi
FROM quotes
WHERE sym = 'AAPL'
ORDER BY sym, ts

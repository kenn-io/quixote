SELECT sym,
       ts,
       price,
       lag(price) OVER (PARTITION BY sym ORDER BY ts) AS prev,
       lead(price) OVER (PARTITION BY sym ORDER BY ts) AS nxt
FROM trades
WHERE sym = 'AAPL'
ORDER BY sym, ts

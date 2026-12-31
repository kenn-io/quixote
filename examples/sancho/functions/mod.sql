SELECT sym,
       ts,
       size,
       ((size % 60) + 60) % 60 AS rem,
       ((-7 % 3) + 3) % 3 AS neg
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

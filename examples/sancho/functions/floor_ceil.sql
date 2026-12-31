SELECT sym,
       ts,
       price,
       CAST(floor(price) AS BIGINT) AS down,
       CAST(ceil(price) AS BIGINT) AS up
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

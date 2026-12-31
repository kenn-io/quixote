SELECT sym,
       ts,
       price,
       CAST(round(price) AS BIGINT) AS whole,
       round(price, 1) AS tenth
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

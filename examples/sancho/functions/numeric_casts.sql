SELECT sym,
       ts,
       CAST(round(price) AS BIGINT) AS as_int,
       CAST(size AS DOUBLE) AS as_flt,
       CAST(round(price, 2) AS DECIMAL(9, 2)) AS as_dec,
       TRY_CAST('42' AS BIGINT) AS parsed
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

SELECT sym,
       ts,
       CAST(size AS VARCHAR) AS t_size,
       CAST(price AS VARCHAR) AS t_price,
       strftime(ts AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS t_ts
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

SELECT sym,
       ts,
       time_bucket(INTERVAL '5 minutes', ts) AS bar,
       date_trunc('day', ts AT TIME ZONE 'America/New_York') AT TIME ZONE 'America/New_York' AS day,
       CAST(date_trunc('week', CAST(ts AT TIME ZONE 'America/New_York' AS DATE)) AS DATE) AS week
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

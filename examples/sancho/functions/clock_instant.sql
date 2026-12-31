SELECT sym,
       ts,
       CAST(ts AT TIME ZONE 'America/New_York' AS TIME) AS clock,
       CAST(CAST(ts AT TIME ZONE 'America/New_York' AS DATE) AS TIMESTAMP) AT TIME ZONE 'America/New_York' AS start,
       (CAST(CAST(ts AT TIME ZONE 'America/New_York' AS DATE) AS TIMESTAMP) + INTERVAL '9 hours 30 minutes') AT TIME ZONE 'America/New_York' AS open
FROM trades
WHERE sym = 'MSFT'
ORDER BY sym, ts

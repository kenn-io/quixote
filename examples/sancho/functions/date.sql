SELECT place,
       ts,
       CAST(ts AT TIME ZONE 'America/New_York' AS DATE) AS ny_day,
       CAST(ts AT TIME ZONE 'America/New_York' AS DATE) AS plain
FROM readings
WHERE place = 'roof'
ORDER BY place, ts

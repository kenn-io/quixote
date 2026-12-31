SELECT place,
       ts,
       CAST(extract(year FROM CAST(ts AT TIME ZONE 'America/New_York' AS DATE)) AS BIGINT) AS y,
       CAST(extract(quarter FROM CAST(ts AT TIME ZONE 'America/New_York' AS DATE)) AS BIGINT) AS q,
       CAST(extract(month FROM CAST(ts AT TIME ZONE 'America/New_York' AS DATE)) AS BIGINT) AS m,
       CAST(extract(day FROM CAST(ts AT TIME ZONE 'America/New_York' AS DATE)) AS BIGINT) AS dn,
       CAST(extract(isodow FROM CAST(ts AT TIME ZONE 'America/New_York' AS DATE)) AS BIGINT) AS wd
FROM readings
WHERE place = 'roof'
ORDER BY place, ts

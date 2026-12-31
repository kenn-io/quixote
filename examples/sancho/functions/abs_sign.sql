SELECT place,
       ts,
       celsius,
       abs(celsius) AS mag,
       CAST(sign(celsius) AS BIGINT) AS dir
FROM readings
WHERE place = 'roof'
ORDER BY place, ts

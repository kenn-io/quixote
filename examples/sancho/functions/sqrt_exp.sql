SELECT place,
       ts,
       celsius,
       CASE WHEN celsius >= 0 THEN round(sqrt(celsius), 2) ELSE NULL END AS root,
       round(exp(celsius / 10.0), 2) AS grow
FROM readings
WHERE place = 'roof'
ORDER BY place, ts

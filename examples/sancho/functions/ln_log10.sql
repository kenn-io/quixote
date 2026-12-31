SELECT place,
       ts,
       celsius,
       CASE WHEN celsius > 0 THEN round(ln(celsius), 2) ELSE NULL END AS nat,
       CASE WHEN celsius > 0 THEN round(log10(celsius), 2) ELSE NULL END AS base10
FROM readings
WHERE place = 'roof'
ORDER BY place, ts

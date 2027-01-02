SELECT sym,
       ts,
       round(sum(bid * held) / sum(held), 4) AS over_time
FROM (
  SELECT t.sym,
         t.ts,
         q.bid,
         date_diff('microsecond',
                   greatest(q.ts, t.ts - INTERVAL 2 MINUTE),
                   least(q.next_ts, t.ts)) AS held
  FROM trades t
  LEFT JOIN (SELECT *, lead(ts) OVER (PARTITION BY sym ORDER BY ts) AS next_ts
             FROM quotes) q
         ON q.sym = t.sym AND q.ts <= t.ts
        AND coalesce(q.next_ts, t.ts) >= t.ts - INTERVAL 2 MINUTE
)
GROUP BY sym, ts
ORDER BY sym, ts

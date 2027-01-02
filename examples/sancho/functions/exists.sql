SELECT t.sym,
       t.ts,
       EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts) AS has_quote
FROM trades t
WHERE t.sym = 'MSFT'
ORDER BY t.sym, t.ts

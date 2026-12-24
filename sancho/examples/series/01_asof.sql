WITH latest AS (  -- An as-of join takes any of several quotes with the same time.
  SELECT * FROM quotes
  QUALIFY row_number() OVER (PARTITION BY sym, ts ORDER BY row DESC) = 1),
matched AS (
  SELECT t.*, q.ts AS quote_ts, q.bid, q.ask
  FROM trades t ASOF LEFT JOIN latest q
    ON t.sym = q.sym AND t.ts >= q.ts),
fresh AS (
  SELECT sym, ts, price,
    CASE WHEN ts - quote_ts <= INTERVAL 5 SECONDS THEN bid END AS bid,
    CASE WHEN ts - quote_ts <= INTERVAL 5 SECONDS THEN ask END AS ask,
    CASE WHEN ts - quote_ts <= INTERVAL 5 SECONDS THEN ts - quote_ts END AS age
  FROM matched)
SELECT *, (price - (bid + ask) / 2) / ((bid + ask) / 2) * 10000 AS slippage
FROM fresh

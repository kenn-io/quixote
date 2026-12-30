CREATE VIEW fills AS
  SELECT "Trade Price" AS price, sym, local AT TIME ZONE 'America/New_York' AS ts FROM trades;
CREATE VIEW middles AS SELECT sym, median(price) AS middle FROM fills GROUP BY sym;

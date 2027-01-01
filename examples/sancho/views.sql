CREATE VIEW fills AS
  SELECT "Trade Price" AS price, sym, local AT TIME ZONE 'America/New_York' AS ts FROM trades;
CREATE VIEW ranked AS SELECT *, rank() OVER (PARTITION BY sym ORDER BY price DESC) AS place FROM fills;

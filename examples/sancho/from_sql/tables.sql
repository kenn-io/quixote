CREATE TABLE customers AS SELECT * FROM (VALUES
  (1::BIGINT, 'Ann', 'DE'),
  (2, 'Bo', 'US'),
  (3, 'Cy', 'US'),
  (4, 'Di', NULL)) AS t(id, name, country);

CREATE TABLE orders AS SELECT * FROM (VALUES
  (10::BIGINT, 1::BIGINT, DATE '2026-01-05', 50.0::DOUBLE, 'paid'),
  (11, 1, DATE '2026-01-20', 70.0, 'open'),
  (12, 2, DATE '2026-02-03', 20.0, 'paid'),
  (13, 3, DATE '2026-02-10', 90.0, 'paid'),
  (14, 9, DATE '2026-02-11', 5.0, 'paid')) AS t(id, customer, day, amount, status);

CREATE TABLE items AS SELECT * FROM (VALUES
  (10::BIGINT, 'pen', 2::BIGINT),
  (10, 'ink', 1),
  (12, 'pen', 5),
  (13, 'cup', 1)) AS t(order_id, product, qty);

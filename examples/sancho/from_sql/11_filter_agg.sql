SELECT
  sum(amount) FILTER (
    WHERE status = 'paid') AS paid,
  count(*) FILTER (
    WHERE status = 'open') AS open
FROM orders;

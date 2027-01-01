SELECT
  region,
  count(*) AS orders,
  sum(amount) AS revenue,
  round(avg(amount), 2) AS avg_order,
  round(100.0 * sum(amount)
    / sum(sum(amount)) OVER (), 1) AS pct_revenue
FROM 'orders/*.parquet'
WHERE status = 'paid'
GROUP BY region
ORDER BY revenue DESC;

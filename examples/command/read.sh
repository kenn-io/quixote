quixote "SELECT region, sum(amount) AS total FROM 'orders.parquet'
  GROUP BY region ORDER BY region"

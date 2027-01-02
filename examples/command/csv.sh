quixote --format csv "SELECT region, amount FROM 'orders.parquet'
  ORDER BY amount" > orders.csv

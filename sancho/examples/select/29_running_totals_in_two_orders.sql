SELECT sale, sum(amount) OVER (ORDER BY sale) AS one, sum(amount) OVER (ORDER BY amount, sale) AS two FROM sales

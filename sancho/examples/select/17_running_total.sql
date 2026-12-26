SELECT dept, sale, sum(amount) OVER w AS total, amount - lag(amount) OVER w AS change FROM sales WINDOW w AS (PARTITION BY dept ORDER BY sale)

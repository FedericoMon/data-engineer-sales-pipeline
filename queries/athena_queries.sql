-- Validación
SELECT * FROM sales LIMIT 10;

-- Revenue por mes
SELECT year, month, SUM(total) AS revenue
FROM sales
GROUP BY year, month
ORDER BY year, month;

-- Top productos
SELECT product_name, SUM(total) AS revenue
FROM sales
GROUP BY product_name
ORDER BY revenue DESC
LIMIT 10;
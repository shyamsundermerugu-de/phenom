
-- ==========================================
-- PHENOM PROJECT - POWER BI REPORTING QUERIES
-- ==========================================

-- 1. Total Revenue
SELECT SUM(sales_amount) AS total_revenue
FROM gold.fact_sales;


-- 2. Total Orders
SELECT COUNT(DISTINCT order_id) AS total_orders
FROM gold.fact_sales;


-- 3. Total Customers
SELECT COUNT(DISTINCT customer_id) AS total_customers
FROM gold.fact_sales;


-- 4. Revenue by Product
SELECT
    p.product_name,
    SUM(f.sales_amount) AS total_revenue
FROM gold.fact_sales f
JOIN gold.dim_product p
    ON f.product_id = p.product_id
GROUP BY p.product_name
ORDER BY total_revenue DESC;


-- 5. Revenue by Customer
SELECT
    c.customer_name,
    SUM(f.sales_amount) AS total_revenue
FROM gold.fact_sales f
JOIN gold.dim_customer c
    ON f.customer_id = c.customer_id
GROUP BY c.customer_name
ORDER BY total_revenue DESC;


-- 6. Revenue by Product Category
SELECT
    p.category,
    SUM(f.sales_amount) AS total_revenue
FROM gold.fact_sales f
JOIN gold.dim_product p
    ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY total_revenue DESC;

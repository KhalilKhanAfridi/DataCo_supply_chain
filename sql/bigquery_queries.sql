-- Replace your-project with your own Google Cloud project ID.
-- 1. Sales and late rate by market
SELECT Market, COUNT(*) AS orders, ROUND(SUM(Sales), 2) AS sales,
       ROUND(AVG(Late_delivery_risk), 3) AS late_rate
FROM `your-project.sales_dw.orders`
GROUP BY Market
ORDER BY sales DESC;

-- 2. Monthly trend
SELECT DATE_TRUNC(order_date, MONTH) AS month, COUNT(*) AS orders,
       ROUND(SUM(Sales), 2) AS sales, ROUND(AVG(Late_delivery_risk), 3) AS late_rate
FROM `your-project.sales_dw.orders`
GROUP BY month
ORDER BY month;

-- 3. Category performance with HAVING
SELECT Category_Name, COUNT(*) AS orders, ROUND(AVG(Order_Profit_Per_Order), 2) AS avg_profit
FROM `your-project.sales_dw.orders`
GROUP BY Category_Name
HAVING orders > 1000
ORDER BY avg_profit DESC;

-- 4. Window rank of regions inside each market
SELECT Market, Order_Region, SUM(Sales) AS sales,
       RANK() OVER (PARTITION BY Market ORDER BY SUM(Sales) DESC) AS rank_in_market
FROM `your-project.sales_dw.orders`
GROUP BY Market, Order_Region
ORDER BY Market, rank_in_market;

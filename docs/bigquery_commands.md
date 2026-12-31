# BigQuery Commands

These are the real Google Cloud / BigQuery commands for this project. Running them requires your own Google account and Google Cloud project. Replace `YOUR_PROJECT_ID` with your project ID.

## 1. Sign in and set the project

```bash
gcloud auth login
gcloud config set project YOUR_PROJECT_ID
gcloud services enable bigquery.googleapis.com
```

## 2. Create datasets

```bash
bq --location=US mk --dataset YOUR_PROJECT_ID:sales_dw
bq --location=US mk --dataset YOUR_PROJECT_ID:survey
bq ls
```

## 3. Load the structured CSV into BigQuery

Run from the repository root after placing the dataset at `data/DataCoSupplyChainDataset.csv`:

```bash
bq load \
  --source_format=CSV \
  --skip_leading_rows=1 \
  --autodetect \
  --replace \
  YOUR_PROJECT_ID:sales_dw.orders_raw \
  data/DataCoSupplyChainDataset.csv
```

Check the loaded table:

```bash
bq show YOUR_PROJECT_ID:sales_dw.orders_raw
bq query --use_legacy_sql=false \
  "SELECT COUNT(*) AS rows FROM \`YOUR_PROJECT_ID.sales_dw.orders_raw\`"
```

## 4. Create a cleaned analytical table

Column names with spaces are quoted with backticks in BigQuery SQL.

```bash
bq query --use_legacy_sql=false <<'SQL'
CREATE OR REPLACE TABLE `YOUR_PROJECT_ID.sales_dw.orders` AS
SELECT
  `Order Id` AS order_id,
  `Order Item Id` AS order_item_id,
  PARSE_DATETIME('%m/%d/%Y %H:%M', `order date (DateOrders)`) AS order_datetime,
  DATE(PARSE_DATETIME('%m/%d/%Y %H:%M', `order date (DateOrders)`)) AS order_date,
  Market AS market,
  `Order Region` AS order_region,
  `Order Country` AS order_country,
  `Category Name` AS category_name,
  `Department Name` AS department_name,
  `Product Name` AS product_name,
  `Customer Segment` AS customer_segment,
  `Shipping Mode` AS shipping_mode,
  `Order Item Quantity` AS quantity,
  `Order Item Product Price` AS unit_price,
  `Order Item Discount Rate` AS discount_rate,
  Sales AS sales,
  `Order Item Total` AS order_item_total,
  `Order Profit Per Order` AS profit,
  SAFE_DIVIDE(`Order Item Total` - `Order Profit Per Order`, `Order Item Quantity`) AS derived_unit_cost,
  `Days for shipment (scheduled)` AS scheduled_days,
  `Days for shipping (real)` AS shipping_days,
  `Delivery Status` AS delivery_status,
  Late_delivery_risk AS late_delivery_risk,
  CURRENT_TIMESTAMP() AS load_data
FROM `YOUR_PROJECT_ID.sales_dw.orders_raw`;
SQL
```

## 5. Analytical queries

```bash
# Sales and late rate by market
bq query --use_legacy_sql=false <<'SQL'
SELECT market, COUNT(*) AS orders, ROUND(SUM(sales), 2) AS sales,
       ROUND(SUM(profit), 2) AS profit, ROUND(AVG(late_delivery_risk), 3) AS late_rate
FROM `YOUR_PROJECT_ID.sales_dw.orders`
GROUP BY market
ORDER BY sales DESC;
SQL

# Monthly trend
bq query --use_legacy_sql=false <<'SQL'
SELECT DATE_TRUNC(order_date, MONTH) AS month, COUNT(*) AS orders,
       ROUND(SUM(sales), 2) AS sales, ROUND(AVG(late_delivery_risk), 3) AS late_rate
FROM `YOUR_PROJECT_ID.sales_dw.orders`
GROUP BY month
ORDER BY month;
SQL

# Category performance
bq query --use_legacy_sql=false <<'SQL'
SELECT category_name, COUNT(*) AS orders, ROUND(SUM(sales), 2) AS sales,
       ROUND(AVG(profit), 2) AS avg_profit, ROUND(AVG(late_delivery_risk), 3) AS late_rate
FROM `YOUR_PROJECT_ID.sales_dw.orders`
GROUP BY category_name
HAVING orders > 1000
ORDER BY sales DESC;
SQL

# Window function: rank regions inside each market
bq query --use_legacy_sql=false <<'SQL'
SELECT market, order_region, ROUND(SUM(sales), 2) AS sales,
       RANK() OVER (PARTITION BY market ORDER BY SUM(sales) DESC) AS rank_in_market,
       DENSE_RANK() OVER (PARTITION BY market ORDER BY SUM(sales) DESC) AS dense_rank_in_market
FROM `YOUR_PROJECT_ID.sales_dw.orders`
GROUP BY market, order_region
ORDER BY market, rank_in_market;
SQL
```

## 6. Export a result table for Power BI / reporting

```bash
bq query --use_legacy_sql=false \
  --destination_table=YOUR_PROJECT_ID:sales_dw.region_summary \
  --replace \
  "SELECT order_region, COUNT(*) AS orders, SUM(sales) AS sales, SUM(profit) AS profit, AVG(late_delivery_risk) AS late_rate FROM \`YOUR_PROJECT_ID.sales_dw.orders\` GROUP BY order_region"
```

## 7. Python load/read-back

```bash
export GCP_PROJECT_ID=YOUR_PROJECT_ID
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/your-service-account.json
python src/bigquery_etl.py
```

Never commit the service-account JSON key to GitHub.

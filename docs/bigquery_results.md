# BigQuery Run Results

BigQuery was run in Google Cloud Console in sandbox mode. No Free Trial, billing, or paid upgrade was accepted.

## Project and tables

- Project: `dataco-supply-chain-analytics`
- Project ID: `skillful-rain-519217-b3`
- Dataset: `sales_dw` (US)
- Raw table: `skillful-rain-519217-b3.sales_dw.orders_raw`
- Cleaned table: `skillful-rain-519217-b3.sales_dw.orders`
- Verified raw row count: **180,519**

The CSV was uploaded with autodetect schema and 1 skipped header row. Column name character map V2 was used because BigQuery rejected field names containing parentheses under the default character map.

## Sales by market

| Market | Orders | Sales | Profit | Late rate |
|---|---:|---:|---:|---:|
| Europe | 50,252 | 10,872,396.80 | 1,169,442.96 | 0.5521 |
| LATAM | 51,594 | 10,277,612.84 | 1,123,321.61 | 0.5436 |
| Pacific Asia | 41,260 | 8,273,743.74 | 857,753.44 | 0.5505 |
| USCA | 25,799 | 5,066,528.71 | 564,313.78 | 0.5480 |
| Africa | 11,614 | 2,294,452.93 | 252,071.18 | 0.5459 |

## Other query results

- Monthly trend: 37 months, 2015-01 to 2018-01. First month 2015-01 had 5,322 orders, sales about 1,051,590, profit about 111,661, late rate about 0.541.
- Top categories by sales: Fishing, Cleats, and Camping & Hiking.
- Top region in each market by sales: West Africa, Western Europe, Central America, Oceania, and West of USA.
- Region ranking used `RANK() OVER (PARTITION BY market ORDER BY total_sales DESC)`.

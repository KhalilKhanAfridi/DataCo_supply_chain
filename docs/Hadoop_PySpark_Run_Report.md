# Hadoop / PySpark Run Report — DataCo Supply Chain Portfolio Project

**Author:** KHALIL UR REHMAN
**Class:** BSDS Group A, 7th Semester
**Topic:** Supply Chain Delivery and Sales Analysis: Predicting Shipping Days and Late-Delivery Risk

This is a personal learning / portfolio run. It is not teacher submission evidence. No screenshots, handwritten logbook, or Git history were fabricated. The terminal logs in `outputs/logs/` are the real outputs of the commands described below.

## 1. Versions actually installed and run

| Tool | Version |
|---|---|
| Java | Temurin OpenJDK 11.0.33.1 |
| Hadoop (HDFS) | 3.4.1, single node, replication 1 |
| Spark / PySpark | 3.5.7 (local[2]) |
| Python | 3.12.3 |
| pandas | 2.1.4 |
| NumPy | 1.26.4 |

Spark was run from the official `spark-3.5.7-bin-without-hadoop` distribution with `SPARK_DIST_CLASSPATH` pointing to the Hadoop 3.4.1 client jars, because the pip download of `pyspark==3.5.7` repeatedly failed with an incomplete download in this environment. Java clients also needed `-Djava.net.preferIPv4Stack=true` in this VM; without it, HDFS RPC responses were misread. Both fixes are recorded in the logs.

## 2. HDFS setup and commands run

Single-node HDFS was configured with `fs.defaultFS = hdfs://localhost:9000`, NameNode web UI on port 9870, replication 1, block size 16 MB, and small daemon heaps (512 MB NameNode/DataNode, 256 MB SecondaryNameNode). NameNode, DataNode and SecondaryNameNode were all running and safe mode was OFF.

Folders created in HDFS:

- `/user/khalil/dataco/raw`
- `/user/khalil/dataco/curated`
- `/user/khalil/dataco/models`
- `/user/khalil/dataco/streaming/input`

Commands run and logged: `hdfs namenode -format`, daemon start/stop, `hdfs dfs -mkdir -p`, `hdfs dfs -put`, `hdfs dfs -ls -R`, `hdfs dfs -cat` (head of description file and dataset), `hdfs dfs -get`, `hdfs dfs -du -h`, `hdfs fsck -files -blocks -locations`, `hdfs dfsadmin -report`, `hdfs dfsadmin -safemode get/wait`, and `jps`.

Raw files in HDFS:

- `/user/khalil/dataco/raw/DataCoSupplyChainDataset.csv` — 95,910,149 bytes (91.5 MiB), 6 blocks, replication 1, fsck HEALTHY
- `/user/khalil/dataco/raw/DescriptionDataCoSupplyChain.csv` — 3,444 bytes

## 3. PySpark cleaning, EDA, SQL, joins and data quality

Script: `src/run_hadoop_pyspark_portfolio.py main`, reading the raw CSV directly from HDFS.

- Raw data: 180,519 rows, 53 columns. Schema and sample printed in the log.
- Cleaning: dropped personal columns (`Customer Email`, `Customer Fname`, `Customer Lname`, `Customer Password`, `Customer Street`), parsed order/shipping dates, derived `derived_unit_cost = (Order Item Total - Order Profit Per Order) / Order Item Quantity`, added `order_year`/`order_month`, and added clearly labelled simulated review columns (`simulated_review_rating`, `simulated_review_comment`, seed 7 — not real customer reviews). Cleaned data: 180,519 rows, 55 columns, no personal columns left.
- Missing values in key columns: 0 in every checked column. Duplicate full rows: 0. Duplicate `Order Item Id` rows: 0.
- Filtering: late orders 98,977; quantity > 1: 81,385; Standard Class: 107,752.
- Grouping by Market (orders / sales / late rate): Europe 50,252 / 10,872,396.80 / 0.5521; LATAM 51,594 / 10,277,612.84 / 0.5436; Pacific Asia 41,260 / 8,273,743.74 / 0.5505; USCA 25,799 / 5,066,528.71 / 0.5480; Africa 11,614 / 2,294,452.93 / 0.5459.
- Top region by sales: Western Europe, 27,109 orders, sales 5,894,380.77, late rate 0.5585.
- Year trend: 2015: 62,650 orders; 2016: 62,550; 2017: 53,196; 2018 (January only): 2,123. Late rate stayed near 0.545–0.563 every year.
- Spark SQL category × shipping mode (with HAVING): Second Class groups show late rates around 0.77 (e.g. Shop By Sport / Second Class: 2,157 orders, avg 4.035 shipping days, late rate 0.7738), while Standard Class groups are around 0.38. Shipping mode is the strongest signal.
- Window function: `rank()` and `dense_rank()` of regions inside each market by sales (full 23-region table in the log).
- Joins: product lookup 118 rows, customer lookup 20,652 rows; left joins kept all 180,519 rows; left-anti unmatched product rows 0, unmatched customer rows 0.
- Data-quality rules (10 rules: missing order id/region/category, invalid quantity/unit price/late flag, discount out of range, negative sales, shipping before order, extreme profit): 0 violations for every rule.

Cleaned data saved back to HDFS and read back (180,519 rows in both formats):

| Format | HDFS path | Size |
|---|---|---|
| Parquet (snappy) | `/user/khalil/dataco/curated/orders_clean_parquet` | 14,839,170 bytes (14.15 MiB), fsck HEALTHY |
| CSV | `/user/khalil/dataco/curated/orders_clean_csv` | 111,003,441 bytes (105.86 MiB) |

Parquet is about 7.5× smaller than CSV for the same cleaned data.

## 4. Spark MLlib results

Features (leakage-safe; `Delivery Status` and `Days for shipping (real)` are not classification features): Market, Order Region, Category Name, Department Name, Customer Segment, Shipping Mode, Order Item Quantity, Order Item Product Price, Order Item Discount Rate, Days for shipment (scheduled). Pipeline: StringIndexer → OneHotEncoder → VectorAssembler → StandardScaler → model. Train/test split: 144,517 / 36,002 rows, seed 7.

### Regression — predict `Days for shipping (real)`

LinearRegression with 5-fold CrossValidator over regParam [0.01, 0.1] × elasticNetParam [0.0, 0.5]. Best: regParam 0.01, elasticNetParam 0.5. CV fit time 121.6 s.

- RMSE: 1.2667
- MAE: 0.9850
- R²: 0.3924

### Classification — predict `Late_delivery_risk`

| Model | Accuracy | F1 | Fit time |
|---|---|---|---|
| Logistic regression (maxIter 50) | 0.6949 | 0.6887 | 16.2 s |
| Random forest (100 trees, depth 5) | 0.6889 | 0.6867 | 26.1 s |

The full 100-tree, depth-5 random forest was run; no reduction was needed. Its largest feature importances were the numeric/scheduled-days features (top values 0.359, 0.320, 0.141, 0.124), which matches the shipping-mode pattern seen in SQL.

Models saved to HDFS (sizes from `hdfs dfs -du -s -h`):

- `/user/khalil/dataco/models/shipping_days_linear_regression` — 21.3 K
- `/user/khalil/dataco/models/late_risk_logistic_regression` — 24.3 K
- `/user/khalil/dataco/models/late_risk_random_forest` — 110.1 K

Each model was reloaded from HDFS and used to predict one new case (Europe, Western Europe, Sporting Goods, Fitness, Consumer, Standard Class, quantity 1, price 327.75, discount rate 0.04, scheduled days 4):

- Regression prediction: 4.00 shipping days (3.997)
- Logistic regression: class 0 (not late), probability [0.630, 0.370]
- Random forest: class 0 (not late), probability [0.586, 0.414]

## 5. Spark Structured Streaming results

The cleaned data was sorted by order date and split into 20 CSV files (`outputs/streaming_files/stream_01.csv` … `stream_20.csv`, 9,026 rows each, last file 9,025; total 180,519 rows, 2015-01-01 to 2018-01-31). Streaming used an explicit schema, `maxFilesPerTrigger = 5`, a 7-day watermark on `order_date`, and 30-day windows grouped by Order Region (total quantity, total sales, late rate, orders).

Append mode (Parquet sink + checkpoint in HDFS), run in stages to test restart behaviour:

1. First 10 files put into `/user/khalil/dataco/streaming/input`: 70 windowed rows emitted, 87,949 orders in emitted windows, watermark 2016-06-04.
2. Remaining 10 files added, same checkpoint: 208 windowed rows, 179,629 orders emitted, watermark 2018-01-24. The remaining 890 orders sit in the final incomplete window and are correctly not emitted in append mode until the watermark passes it.
3. Restart with no new files (duplicate check): still 208 rows and 179,629 orders — no duplicates, checkpoint recovery works.

Update mode (memory sink, same stream/window): 222 rows, because update mode also shows the still-open final windows that append mode holds back. This is the expected append vs update difference.

HDFS streaming sizes: input 11.7 M, windowed Parquet output 88.8 K, checkpoint 28.2 K.

## 6. Log files

All real terminal output is in `outputs/logs/`:

- `00_versions.log` — Java/Hadoop/Python/PySpark versions
- `01_hdfs_setup_and_commands.log` — HDFS format, daemons, mkdir/put/ls/cat/get/du/fsck
- `01b_hdfs_restart_blocksize_fix.log`, `01c_hdfs_bind_fix.log`, `01d_hdfs_port19000_fix.log`, `01e_hdfs_ipv4_fix_port9000.log` — restart/fix history, ending healthy on port 9000
- `02_pyspark_main_ml.log` — PySpark cleaning/EDA/SQL/window/joins/data quality + MLlib (includes the earlier failed attempts before the IPv4 fix, then the successful rerun)
- `03_hdfs_curated_models_sizes.log` — curated CSV/Parquet and model sizes, fsck
- `04_streaming_prep.log` — 20 streaming files with row counts and date ranges
- `05_streaming_append.log` — append mode stages 1–3 including restart/duplicate check
- `06_streaming_update.log` — update mode and streaming HDFS sizes

Machine-readable summary: `outputs/hadoop_pyspark_summary.json`.

## 7. What was not run, and why

- **BigQuery / ETL:** needs Khalil's own Google Cloud account and credentials. `sql/bigquery_queries.sql` and `src/bigquery_etl.py` are included as guides only; no BigQuery results were produced or claimed.
- **YouTube / API sentiment:** needs Khalil's own API key/account. Not run; no results claimed.
- **Power BI:** needs Power BI Desktop on Windows. `docs/powerbi_guide.md` is a guide only; no dashboard was produced or claimed.
- **Screenshots, handwritten logbook, Git history, teacher stage-review evidence:** not created. This bundle is for personal learning/portfolio only.

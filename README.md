# DataCo Supply Chain Analytics

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.7-E25A1C?logo=apachespark&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-3.4.1-66CCFF?logo=apachehadoop&logoColor=black)
![License](https://img.shields.io/badge/License-MIT-green)

An end-to-end Big Data Analytics portfolio project analysing **180,519 supply-chain order lines** to understand delivery performance and predict **shipping days** and **late-delivery risk**.

**Author:** KHALIL UR REHMAN · BSDS Group A, 7th Semester

![Sales by region](outputs/charts/sales_by_region.png)

## Key results

| Metric | Result |
|---|---:|
| Rows / columns | 180,519 / 53 |
| Date range | 2015-01-01 to 2018-01-31 |
| Markets / regions / categories | 5 / 23 / 50 |
| Total sales | 36,784,735.01 |
| Total profit | 3,966,902.97 |
| Late-delivery rate | 54.8% |
| Average shipping time | 3.50 days |
| Regression RMSE / MAE / R² | 1.267 / 0.985 / 0.392 |
| Logistic regression accuracy / F1 | 0.695 / 0.689 |
| Random forest accuracy / F1 | 0.689 / 0.687 |

## What was built

- Single-node **Hadoop 3.4.1 HDFS** ingestion and file operations with real logs
- **PySpark 3.5.7** cleaning, EDA, Spark SQL, window functions, joins, and data-quality rules
- **Spark MLlib** regression and classification pipelines with leakage-safe features
- **Spark Structured Streaming** with explicit schema, watermark, checkpointing, append/update modes, and restart recovery
- Curated CSV/Parquet comparison: Parquet **14.15 MiB** vs CSV **105.86 MiB**
- Power BI dashboard: [`powerbi/DataCo_Supply_Chain_Analytics.pbix`](powerbi/DataCo_Supply_Chain_Analytics.pbix) with the embedded DataCo dataset and five report pages: Page 1 Executive Overview, Regional & Map Analysis, Category & Profitability, Shipping & Customer Analysis, and Risk & Fraud Analysis
- BigQuery run in Google Cloud Console sandbox: dataset `sales_dw`, raw and cleaned tables, verified 180,519 rows, analytical SQL results in [`docs/bigquery_results.md`](docs/bigquery_results.md)

## Architecture

```mermaid
flowchart LR
    A[DataCo structured CSV] --> B[HDFS raw zone]
    B --> C[PySpark cleaning and EDA]
    C --> D[Curated Parquet]
    D --> E[Spark SQL and joins]
    D --> F[MLlib models]
    D --> G[Structured Streaming]
    E --> H[Tables and charts]
    F --> H
    G --> H
    H --> I[Dashboard and reports]
```

## Executed notebooks

1. `notebooks/01_hdfs_pyspark_setup_and_loading.ipynb` — HDFS commands, Spark setup, dataset verification
2. `notebooks/02_pyspark_cleaning_eda_data_quality.ipynb` — cleaning, EDA, missing/duplicate checks, data-quality rules
3. `notebooks/03_spark_sql_joins_window_functions.ipynb` — Spark SQL, lookup joins, unmatched-key checks, ranking windows
4. `notebooks/04_spark_mllib_regression_classification.ipynb` — leakage-safe MLlib regression/classification with metrics
5. `notebooks/05_structured_streaming.ipynb` — explicit schema, watermark, 30-day windows, checkpoint restart

All five notebooks were executed and contain outputs in their cells.

## Repository structure

```text
.
├── powerbi/              # .pbix dashboard, DAX measures and theme
├── data/                 # dataset download instructions; raw CSV is not committed
├── docs/                 # reports, data dictionary, architecture, BigQuery commands/results
├── notebooks/            # 5 executed PySpark notebooks with outputs in cells
├── outputs/
│   ├── charts/           # generated charts
│   ├── logs/             # real HDFS/PySpark/streaming/SQL logs
│   └── tables/           # aggregated result tables
├── sql/                  # BigQuery analytical queries
└── src/                  # cleaning, analysis, Hadoop/PySpark, streaming, quality, ETL code
```

## Dataset

Source: [DataCo Smart Supply Chain for Big Data Analysis](https://www.kaggle.com/datasets/shashwatwork/dataco-smart-supply-chain-for-big-data-analysis), originally published on [Mendeley Data](https://data.mendeley.com/datasets/8gx2fvg2k6/5).

Download `DataCoSupplyChainDataset.csv` and place it at:

```text
data/DataCoSupplyChainDataset.csv
```

The raw CSV is intentionally excluded from Git because of its size. See [`data/README.md`](data/README.md).

## Reproduce

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python src/run_portfolio_analysis.py data/DataCoSupplyChainDataset.csv
```

For the Hadoop/PySpark run, install OpenJDK 11, Hadoop 3.4.1, and Spark 3.5.7, start single-node HDFS, then run:

```bash
python src/run_hadoop_pyspark_portfolio.py
```

Use [`docs/bigquery_commands.md`](docs/bigquery_commands.md) for the real BigQuery commands and [`powerbi/README.md`](powerbi/README.md) for the included `.pbix` dashboard details.

## Modelling notes

- Regression target: `Days for shipping (real)`
- Classification target: `Late_delivery_risk`
- Features: market, region, category, department, customer segment, shipping mode, quantity, unit price, discount rate, and scheduled shipping days
- Leakage control: `Delivery Status` and actual shipping days are excluded from classification features
- `derived_unit_cost` is calculated from order total, profit, and quantity
- Review rating/comment fields are simulated with seed 7 for text-analysis practice and are clearly labelled

## Limitations

- Historical data from 2015–2018; results are a learning model, not a current business forecast
- Unit cost is derived rather than directly observed
- Simulated reviews are not real customer opinions
- BigQuery was run in sandbox mode without billing; sandbox tables may expire under Google Cloud sandbox limits

## Reports

- [Hadoop/PySpark run report](docs/Hadoop_PySpark_Run_Report.md)
- [Data dictionary](docs/data_dictionary.md)
- [Architecture](docs/architecture.md)
- [BigQuery commands](docs/bigquery_commands.md)
- [BigQuery run results](docs/bigquery_results.md)
- [Power BI dashboard](powerbi/README.md)

## Licence

Code in this repository is released under the MIT Licence. The dataset remains under its original licence; see the dataset source pages.

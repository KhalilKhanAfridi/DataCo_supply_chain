# Architecture

```mermaid
flowchart LR
    A[DataCo structured CSV] --> B[HDFS raw zone]
    B --> C[PySpark cleaning and EDA]
    C --> D[Curated Parquet]
    D --> E[Spark SQL and joins]
    D --> F[MLlib regression and classification]
    D --> G[Structured Streaming]
    E --> H[Result tables and charts]
    F --> H
    G --> H
    H --> I[Interactive dashboard]
    H --> J[Reports]
```

## Components

| Layer | Technology | Purpose |
|---|---|---|
| Storage | Hadoop HDFS 3.4.1 | Raw and curated data, models, streaming checkpoints |
| Processing | PySpark 3.5.7 | Cleaning, EDA, SQL, joins, quality rules |
| Machine learning | Spark MLlib | Shipping-days regression and late-risk classification |
| Streaming | Spark Structured Streaming | Watermarked regional aggregation and recovery |
| Analytics | SQL, pandas, charts | Business summaries and visual analysis |
| Presentation | Power BI (.pbix), reports, slides, poster | Presentation of results |
| Cloud analytics | BigQuery (sandbox) | Cloud SQL analysis of the same dataset |

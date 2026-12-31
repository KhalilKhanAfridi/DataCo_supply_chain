"""Example BigQuery ETL for personal learning.

Set GOOGLE_APPLICATION_CREDENTIALS to your own service-account JSON path.
Never commit the JSON key file to Git.
"""
import os
import pandas as pd
from google.cloud import bigquery

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "your-project")
DATASET = "sales_dw"
TABLE = "orders"

def main():
    df = pd.read_parquet("outputs/orders_clean.parquet")
    df["load_data"] = pd.Timestamp.utcnow()
    destination = f"{PROJECT_ID}.{DATASET}.{TABLE}"
    df.to_gbq(destination, project_id=PROJECT_ID, if_exists="replace")
    client = bigquery.Client(project=PROJECT_ID)
    query = f"SELECT COUNT(*) AS rows FROM `{destination}`"
    print(client.query(query).result().to_dataframe())

if __name__ == "__main__":
    main()

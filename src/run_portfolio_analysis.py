"""Run the DataCo portfolio analysis locally.

Usage:
    python src/run_portfolio_analysis.py data/DataCoSupplyChainDataset.csv

Outputs are written to outputs/. The raw dataset is never copied into outputs.
Local model run uses scikit-learn equivalents of the PySpark ML pipeline in
notebooks/03_machine_learning.ipynb.
"""
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LinearRegression, LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import clean_orders

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
CHARTS = OUT / "charts"
TABLES = OUT / "tables"

REQUIRED = [
    "Type", "Days for shipping (real)", "Days for shipment (scheduled)",
    "Delivery Status", "Late_delivery_risk", "Category Name", "Customer Id",
    "Customer Segment", "Department Name", "Latitude", "Longitude", "Market",
    "Order City", "Order Country", "order date (DateOrders)", "Order Id",
    "Order Item Discount Rate", "Order Item Id", "Order Item Product Price",
    "Order Item Quantity", "Sales", "Order Item Total", "Order Profit Per Order",
    "Order Region", "Product Card Id", "Product Name",
    "shipping date (DateOrders)", "Shipping Mode",
]

def save_bar(series, title, xlabel, filename):
    fig, ax = plt.subplots(figsize=(10, 5.5))
    series.plot(kind="barh", ax=ax, color="#1f4e79")
    ax.set_title(title); ax.set_xlabel(xlabel); ax.set_ylabel("")
    fig.tight_layout(); fig.savefig(CHARTS / filename, dpi=180); plt.close(fig)

def main(dataset_path):
    CHARTS.mkdir(parents=True, exist_ok=True)
    TABLES.mkdir(parents=True, exist_ok=True)
    raw = pd.read_csv(dataset_path, encoding="latin1", low_memory=False)
    missing_required = [c for c in REQUIRED if c not in raw.columns]
    df = clean_orders(raw)
    df["order_year"] = df["order date (DateOrders)"].dt.year
    df["order_month"] = df["order date (DateOrders)"].dt.to_period("M").astype(str)

    summary = {
        "source_file": Path(dataset_path).name,
        "rows": int(len(raw)),
        "columns": int(raw.shape[1]),
        "required_columns_missing": missing_required,
        "date_min": str(df["order date (DateOrders)"].min()),
        "date_max": str(df["order date (DateOrders)"].max()),
        "markets": sorted(df["Market"].dropna().unique().tolist()),
        "regions": int(df["Order Region"].nunique()),
        "categories": int(df["Category Name"].nunique()),
        "departments": sorted(df["Department Name"].dropna().unique().tolist()),
        "shipping_modes": sorted(df["Shipping Mode"].dropna().unique().tolist()),
        "total_sales": float(df["Sales"].sum()),
        "total_profit": float(df["Order Profit Per Order"].sum()),
        "late_rate": float(df["Late_delivery_risk"].mean()),
        "avg_shipping_days": float(df["Days for shipping (real)"].mean()),
        "duplicate_rows": int(raw.duplicated().sum()),
        "missing_cells": int(raw.isna().sum().sum()),
    }

    def agg(group_cols, filename):
        out = (df.groupby(group_cols, dropna=False)
               .agg(orders=("Order Id", "count"), sales=("Sales", "sum"),
                    profit=("Order Profit Per Order", "sum"),
                    quantity=("Order Item Quantity", "sum"),
                    late_rate=("Late_delivery_risk", "mean"),
                    avg_shipping_days=("Days for shipping (real)", "mean"))
               .reset_index().sort_values("sales", ascending=False))
        out.to_csv(TABLES / filename, index=False)
        return out

    by_market = agg(["Market"], "sales_by_market.csv")
    by_region = agg(["Order Region"], "sales_by_region.csv")
    by_category = agg(["Category Name"], "sales_by_category.csv")
    by_shipping = agg(["Shipping Mode"], "sales_by_shipping_mode.csv")
    by_year = agg(["order_year"], "sales_by_year.csv").sort_values("order_year")
    by_month = agg(["order_month"], "sales_by_month.csv").sort_values("order_month")

    save_bar(by_region.set_index("Order Region")["sales"].sort_values(),
             "Sales by Order Region", "Sales", "sales_by_region.png")
    save_bar(by_region.set_index("Order Region")["late_rate"].sort_values(),
             "Late-delivery rate by Order Region", "Late rate", "late_rate_by_region.png")
    save_bar(by_category.head(15).set_index("Category Name")["sales"].sort_values(),
             "Top 15 categories by sales", "Sales", "sales_by_category.png")
    fig, ax = plt.subplots(figsize=(10, 5.5))
    ax.plot(by_month["order_month"], by_month["sales"], color="#1f4e79")
    ax.set_title("Monthly sales trend"); ax.set_ylabel("Sales")
    plt.setp(ax.get_xticklabels(), rotation=60, ha="right")
    ax.xaxis.set_major_locator(plt.MaxNLocator(12))
    fig.tight_layout(); fig.savefig(CHARTS / "monthly_sales_trend.png", dpi=180); plt.close(fig)

    # Data-quality rules
    rules = {
        "missing_order_id": df["Order Id"].isna(),
        "missing_region": df["Order Region"].isna(),
        "invalid_quantity": df["Order Item Quantity"] <= 0,
        "invalid_unit_price": df["Order Item Product Price"] <= 0,
        "discount_out_of_range": ~df["Order Item Discount Rate"].between(0, 1),
        "negative_sales": df["Sales"] < 0,
        "invalid_late_flag": ~df["Late_delivery_risk"].isin([0, 1]),
        "missing_category": df["Category Name"].isna(),
        "shipping_before_order": df["shipping date (DateOrders)"] < df["order date (DateOrders)"],
        "extreme_profit_abs_gt_10000": df["Order Profit Per Order"].abs() > 10000,
        "duplicate_order_item_id": df.duplicated("Order Item Id", keep=False),
    }
    quality = pd.DataFrame([{"rule": k, "violations": int(v.sum())} for k, v in rules.items()])
    quality.to_csv(TABLES / "data_quality_rules.csv", index=False)
    summary["data_quality"] = quality.to_dict("records")

    # Machine learning (leakage-safe features)
    categorical = ["Market", "Order Region", "Category Name", "Department Name", "Customer Segment", "Shipping Mode"]
    numeric = ["Order Item Quantity", "Order Item Product Price", "Order Item Discount Rate", "Days for shipment (scheduled)"]
    X = df[categorical + numeric]
    preprocessor = ColumnTransformer([
        ("cat", Pipeline([("imputer", SimpleImputer(strategy="most_frequent")),
                          ("onehot", OneHotEncoder(handle_unknown="ignore"))]), categorical),
        ("num", Pipeline([("imputer", SimpleImputer(strategy="median")),
                          ("scaler", StandardScaler())]), numeric),
    ])

    y_reg = df["Days for shipping (real)"]
    X_train, X_test, y_train, y_test = train_test_split(X, y_reg, test_size=0.2, random_state=7)
    reg = Pipeline([("prep", preprocessor), ("model", LinearRegression())]).fit(X_train, y_train)
    pred = reg.predict(X_test)
    summary["regression"] = {
        "target": "Days for shipping (real)", "train_rows": int(len(X_train)), "test_rows": int(len(X_test)),
        "rmse": float(mean_squared_error(y_test, pred) ** 0.5),
        "mae": float(mean_absolute_error(y_test, pred)),
        "r2": float(r2_score(y_test, pred)),
    }

    y_clf = df["Late_delivery_risk"].astype(int)
    X_train, X_test, y_train, y_test = train_test_split(X, y_clf, test_size=0.2, random_state=7, stratify=y_clf)
    summary["classification"] = {"target": "Late_delivery_risk", "train_rows": int(len(X_train)), "test_rows": int(len(X_test)), "models": {}}
    for name, model in [
        ("logistic_regression", LogisticRegression(max_iter=1000)),
        ("random_forest", RandomForestClassifier(n_estimators=100, max_depth=5, random_state=7, n_jobs=-1)),
    ]:
        fitted = Pipeline([("prep", preprocessor), ("model", model)]).fit(X_train, y_train)
        pred = fitted.predict(X_test)
        summary["classification"]["models"][name] = {
            "accuracy": float(accuracy_score(y_test, pred)),
            "f1": float(f1_score(y_test, pred)),
        }
        if name == "random_forest":
            names = fitted.named_steps["prep"].get_feature_names_out()
            importance = pd.DataFrame({"feature": names, "importance": fitted.named_steps["model"].feature_importances_})
            importance.sort_values("importance", ascending=False).head(20).to_csv(TABLES / "random_forest_feature_importance.csv", index=False)
            top = importance.sort_values("importance").tail(15)
            fig, ax = plt.subplots(figsize=(10, 6))
            ax.barh(top["feature"], top["importance"], color="#1f4e79")
            ax.set_title("Random forest feature importance (top 15)")
            fig.tight_layout(); fig.savefig(CHARTS / "feature_importance.png", dpi=180); plt.close(fig)

    # Simulated-review sentiment summary (labelled simulated)
    sentiment = (df.groupby("simulated_review_rating")
                 .agg(rows=("Order Id", "count"), late_rate=("Late_delivery_risk", "mean"))
                 .reset_index())
    sentiment.to_csv(TABLES / "simulated_review_summary.csv", index=False)

    (OUT / "results_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))

if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data/DataCoSupplyChainDataset.csv")

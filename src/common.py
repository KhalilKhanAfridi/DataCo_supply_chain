"""Shared cleaning helpers for the DataCo portfolio project."""
import numpy as np
import pandas as pd

PERSONAL_COLUMNS = [
    "Customer Email", "Customer Fname", "Customer Lname",
    "Customer Password", "Customer Street",
]

POSITIVE_REVIEWS = [
    "Delivery was on time and the product quality was good.",
    "Good service, packaging was safe and delivery was smooth.",
    "I am satisfied with the order and the delivery experience.",
]
NEUTRAL_REVIEWS = [
    "Delivery was acceptable but tracking could be better.",
    "Product is fine, delivery time was average.",
    "Overall okay experience, nothing special.",
]
NEGATIVE_REVIEWS = [
    "Delivery was late and I am not satisfied with the service.",
    "Order arrived after the expected date, poor experience.",
    "Late delivery caused problems, improvement is needed.",
]

def clean_orders(df: pd.DataFrame) -> pd.DataFrame:
    """Drop personal columns, parse dates, derive cost, add labelled simulated reviews."""
    df = df.copy()
    df = df.drop(columns=[c for c in PERSONAL_COLUMNS if c in df.columns], errors="ignore")
    for col in ["order date (DateOrders)", "shipping date (DateOrders)"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    qty = df["Order Item Quantity"].replace(0, np.nan)
    df["derived_unit_cost"] = (df["Order Item Total"] - df["Order Profit Per Order"]) / qty
    rng = np.random.default_rng(7)
    ratings, comments = [], []
    for late in df["Late_delivery_risk"].fillna(0).astype(int):
        if late == 1:
            ratings.append(int(rng.integers(1, 3)))
            comments.append(str(rng.choice(NEGATIVE_REVIEWS)))
        else:
            ratings.append(int(rng.integers(3, 6)))
            comments.append(str(rng.choice(POSITIVE_REVIEWS + NEUTRAL_REVIEWS)))
    df["simulated_review_rating"] = ratings
    df["simulated_review_comment"] = comments
    return df

def product_lookup(df: pd.DataFrame) -> pd.DataFrame:
    cols = ["Product Card Id", "Product Name", "Category Name", "Department Name", "Product Price"]
    return df[[c for c in cols if c in df.columns]].drop_duplicates("Product Card Id")

def customer_lookup(df: pd.DataFrame) -> pd.DataFrame:
    cols = ["Customer Id", "Customer Segment", "Customer City", "Customer State", "Customer Country"]
    return df[[c for c in cols if c in df.columns]].drop_duplicates("Customer Id")

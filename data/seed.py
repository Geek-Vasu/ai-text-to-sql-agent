#!/usr/bin/env python3
"""
data/seed.py — Clean ETL for Olist dataset → star schema
"""

import logging
import os
from datetime import datetime
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.orm import Session

from model.database import get_engine
from model.schema import (
Base,
DimGeography,
DimProducts,
DimReviews,
DimSellers,
DimUsers,
FactOrders,
)

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)

RAW_DIR = Path(__file__).parent / "raw"

CSV_FILES = {
"orders": "olist_orders_dataset.csv",
"order_items": "olist_order_items_dataset.csv",
"customers": "olist_customers_dataset.csv",
"products": "olist_products_dataset.csv",
"sellers": "olist_sellers_dataset.csv",
"geolocation": "olist_geolocation_dataset.csv",
"reviews": "olist_order_reviews_dataset.csv",
}

BRL_TO_USD = 0.20

# ---------------- USERS ----------------

def load_dim_users(df, engine):
    logger.info("Loading dim_users...")
    df["user_id"] = df["customer_unique_id"]
    df["city"] = df["customer_city"].astype(str).str.title()
    df["state"] = df["customer_state"].astype(str).str.upper()

    df = df.drop_duplicates(subset=["user_id"])

    records = df[["user_id", "city", "state"]].to_dict("records")

    for r in records:
        r["signup_country_code"] = "BR"
        r["is_active_member"] = True

    with Session(engine) as session:
        session.bulk_insert_mappings(DimUsers, records)
        session.commit()

# ---------------- PRODUCTS ----------------

def load_dim_products(df, engine):
    logger.info("Loading dim_products...")
    df["category"] = (
        df.get("product_category_name_english", df.get("product_category_name"))
        .astype(str)
        .str.replace("_", " ")
        .str.title()
    )

    records = []
    for _, row in df.iterrows():
        photos = row.get("product_photos_qty")

        records.append({
            "product_id": row["product_id"],
            "category_name": row["category"],
            "photos_qty": int(photos) if pd.notna(photos) else 0,
        })

    with Session(engine) as session:
        session.bulk_insert_mappings(DimProducts, records)
        session.commit()

# ---------------- SELLERS ----------------

def load_dim_sellers(df, engine):
    logger.info("Loading dim_sellers...")
    df["seller_city"] = df["seller_city"].astype(str).str.title()
    df["seller_state"] = df["seller_state"].astype(str).str.upper()

    records = df.to_dict("records")

    with Session(engine) as session:
        session.bulk_insert_mappings(DimSellers, records)
        session.commit()

# ---------------- GEOGRAPHY ----------------

def load_dim_geography(df, engine):
    logger.info("Loading dim_geography...")
    df["zip_code_prefix"] = df["geolocation_zip_code_prefix"].astype(str).str.zfill(5)
    df["city"] = df["geolocation_city"].astype(str).str.strip().str.title()
    df["state"] = df["geolocation_state"].astype(str).str.strip().str.upper()

    df = df.drop_duplicates(subset=["zip_code_prefix", "city"])

    records = [
        {
            "zip_code_prefix": row["zip_code_prefix"],
            "city": row["city"],
            "state": row["state"],
            "lat": row["geolocation_lat"],
            "lng": row["geolocation_lng"],
        }
        for _, row in df.iterrows()
    ]

    with Session(engine) as session:
        session.bulk_insert_mappings(DimGeography, records)
        session.commit()

# ---------------- FACT ORDERS ----------------

def load_fact_orders(orders_df, items_df, customers_df, engine):
    logger.info("Loading fact_orders...")
    cust_map = customers_df.set_index("customer_id")["customer_unique_id"].to_dict()

    merged = pd.merge(orders_df, items_df, on="order_id", how="left")

    merged = merged.groupby("order_id").agg({
        "customer_id": "first",
        "product_id": "first",
        "seller_id": "first",
        "price": "sum",
        "freight_value": "sum",
        "order_status": "first",
        "order_purchase_timestamp": "first"
    }).reset_index()

    records = []
    for _, row in merged.iterrows():
        records.append({
            "order_id": row["order_id"],
            "user_id": cust_map.get(row["customer_id"]),
            "product_id": row["product_id"],
            "seller_id": row["seller_id"],
            "order_total_usd": float(row["price"]) * BRL_TO_USD,
            "freight_value_usd": float(row["freight_value"]) * BRL_TO_USD,
            "order_status": row["order_status"],
            "created_at": pd.to_datetime(row["order_purchase_timestamp"], errors="coerce") or datetime.utcnow(),
        })

    with Session(engine) as session:
        for i in range(0, len(records), 2000):
            session.bulk_insert_mappings(FactOrders, records[i:i+2000])
            session.commit()

# ---------------- REVIEWS ----------------

def load_dim_reviews(df, engine):
    logger.info("Loading dim_reviews...")
    df = df.sort_values(by="review_creation_date", ascending=False)

    # First drop duplicates on review_id (keep most recent per review)
    df = df.drop_duplicates(subset=["review_id"], keep="first")
    # Then drop duplicates on order_id (keep most recent per order)
    df = df.drop_duplicates(subset=["order_id"], keep="first")

    with get_engine().connect() as conn:
        valid_orders = {r[0] for r in conn.execute(text("SELECT order_id FROM fact_orders"))}

    records = [
        {
            "review_id": row["review_id"],
            "order_id": row["order_id"],
            "review_score": row["review_score"],
            "review_comment": row.get("review_comment_message"),
        }
        for _, row in df.iterrows()
        if row["order_id"] in valid_orders
    ]

    with Session(engine) as session:
        for i in range(0, len(records), 2000):
            session.bulk_insert_mappings(DimReviews, records[i:i+2000])
            session.commit()

# ---------------- MAIN ----------------

def seed():
    engine = get_engine()
    Base.metadata.create_all(engine)

    logger.info("Reading CSVs...")

    orders = pd.read_csv(RAW_DIR / CSV_FILES["orders"])
    items = pd.read_csv(RAW_DIR / CSV_FILES["order_items"])
    customers = pd.read_csv(RAW_DIR / CSV_FILES["customers"])
    products = pd.read_csv(RAW_DIR / CSV_FILES["products"])
    sellers = pd.read_csv(RAW_DIR / CSV_FILES["sellers"])
    geo = pd.read_csv(RAW_DIR / CSV_FILES["geolocation"])
    reviews = pd.read_csv(RAW_DIR / CSV_FILES["reviews"])

    load_dim_users(customers, engine)
    load_dim_products(products, engine)
    load_dim_sellers(sellers, engine)
    load_dim_geography(geo, engine)

    load_fact_orders(orders, items, customers, engine)

    load_dim_reviews(reviews, engine)

    logger.info("✅ Seed complete!")


if __name__ == "__main__":
    seed()

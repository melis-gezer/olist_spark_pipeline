from pathlib import Path
from typing import Tuple

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.config import BRONZE_DIR, SILVER_DIR


# ---------- READ BRONZE TABLES ----------


def read_bronze_tables() -> Tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """
    Read bronze parquet files into Spark DataFrames.
    """

    spark = get_spark("silver_core")

    customers_path = str(BRONZE_DIR / "customers.parquet")
    orders_path = str(BRONZE_DIR / "orders.parquet")
    items_path = str(BRONZE_DIR / "order_items.parquet")
    payments_path = str(BRONZE_DIR / "payments.parquet")

    customers_df = spark.read.parquet(customers_path)
    orders_df = spark.read.parquet(orders_path)
    items_df = spark.read.parquet(items_path)
    payments_df = spark.read.parquet(payments_path)

    return customers_df, orders_df, items_df, payments_df


# ---------- TRANSFORM TO SILVER ----------


def aggregate_items(items_df: DataFrame) -> DataFrame:
    """
    One row per order_id with item-level metrics:
    - items_count
    - items_price_total
    - freight_total
    - distinct_products
    - distinct_sellers
    """

    agg = (
        items_df.groupBy("order_id")
        .agg(
            F.count("*").alias("items_count"),
            F.sum("price").alias("items_price_total"),
            F.sum("freight_value").alias("freight_total"),
            F.countDistinct("product_id").alias("distinct_products"),
            F.countDistinct("seller_id").alias("distinct_sellers"),
        )
    )

    return agg


def aggregate_payments(payments_df: DataFrame) -> DataFrame:
    """
    One row per order_id with payment-level metrics:
    - payment_value_total
    - max_installments
    - main_payment_type (first non-null)
    """

    agg = (
        payments_df.groupBy("order_id")
        .agg(
            F.sum("payment_value").alias("payment_value_total"),
            F.max("payment_installments").alias("max_installments"),
            F.first("payment_type", ignorenulls=True).alias("main_payment_type"),
        )
    )

    return agg


def build_silver_core(
    customers_df: DataFrame,
    orders_df: DataFrame,
    items_df: DataFrame,
    payments_df: DataFrame,
) -> DataFrame:
    """
    Build the main silver 'orders_enriched' table.

    Grain: 1 row per order_id.
    """

    # 1) aggregate items & payments on order level
    items_agg = aggregate_items(items_df)
    payments_agg = aggregate_payments(payments_df)

    # 2) join orders with customers (to bring customer demographics)
    #    customers & orders both have customer_id
    orders_customers = (
        orders_df
        .join(customers_df, on="customer_id", how="left")
    )

    # 3) join item / payment aggregates on order_id
    orders_items = orders_customers.join(items_agg, on="order_id", how="left")
    silver_df = orders_items.join(payments_agg, on="order_id", how="left")

    # 4) derive a few convenient metrics
    silver_df = silver_df.withColumn(
        "order_gross_value",
        F.col("items_price_total") + F.col("freight_total")
    )

    silver_df = silver_df.withColumn(
        "has_multiple_items",
        (F.col("items_count") > F.lit(1)).cast("boolean")
    )

    # (optional) you could also ensure a column order here, but not required
    return silver_df


# ---------- WRITE SILVER TABLE ----------


def write_silver_core(df: DataFrame) -> Path:
    output_path: Path = SILVER_DIR / "orders_enriched.parquet"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    pdf.to_parquet(
        output_path,
        index=False,
        engine="pyarrow",
        coerce_timestamps="us",
        allow_truncated_timestamps=True,
    )

    print(f"wrote silver orders to {output_path}")
    return output_path


# ---------- MAIN ENTRYPOINT ----------


def main():
    customers_df, orders_df, items_df, payments_df = read_bronze_tables()
    silver_df = build_silver_core(
        customers_df=customers_df,
        orders_df=orders_df,
        items_df=items_df,
        payments_df=payments_df,
    )
    write_silver_core(silver_df)


if __name__ == "__main__":
    main()

from pathlib import Path
from typing import Tuple

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.config import SILVER_DIR, GOLD_DIR


# ---------- READ SILVER TABLE ----------


def read_silver_orders() -> DataFrame:
    """
    Read the silver 'orders_enriched' table into a Spark DataFrame.
    Grain: one row per order_id.
    """
    spark = get_spark("gold_kpis")
    path = str(SILVER_DIR / "orders_enriched.parquet")
    df = spark.read.parquet(path)
    return df


# ---------- GOLD TRANSFORMS ----------


def compute_daily_orders(df: DataFrame) -> DataFrame:
    """
    Build a daily orders KPI table.

    Grain: one row per order_date.
    Metrics:
      - orders_count
      - distinct_customers
      - revenue (sum of payment_value_total)
      - freight_revenue (sum of freight_total)
      - avg_order_value
      - canceled_orders
    """

    df_with_date = df.withColumn(
        "order_date",
        F.to_date("order_purchase_timestamp")
    )

    daily = (
        df_with_date
        .groupBy("order_date")
        .agg(
            F.count("*").alias("orders_count"),
            F.countDistinct("customer_id").alias("distinct_customers"),
            F.sum("payment_value_total").alias("revenue"),
            F.sum("freight_total").alias("freight_revenue"),
            F.avg("payment_value_total").alias("avg_order_value"),
            F.sum(
                F.when(F.col("order_status") == "canceled", 1).otherwise(0)
            ).alias("canceled_orders"),
        )
        .orderBy("order_date")
    )

    return daily


def compute_state_orders(df: DataFrame) -> DataFrame:
    """
    Build a state-level KPI table.

    Grain: one row per customer_state.
    Metrics:
      - orders_count
      - distinct_customers
      - revenue
      - avg_order_value
    """

    state = (
        df.groupBy("customer_state")
        .agg(
            F.count("*").alias("orders_count"),
            F.countDistinct("customer_id").alias("distinct_customers"),
            F.sum("payment_value_total").alias("revenue"),
            F.avg("payment_value_total").alias("avg_order_value"),
        )
        .orderBy("customer_state")
    )

    return state


def compute_payment_type_orders(df: DataFrame) -> DataFrame:
    """
    Build a payment-type KPI table.

    Grain: one row per main_payment_type.
    Metrics:
      - orders_count
      - revenue
      - avg_order_value
      - avg_installments
    """

    payment = (
        df.groupBy("main_payment_type")
        .agg(
            F.count("*").alias("orders_count"),
            F.sum("payment_value_total").alias("revenue"),
            F.avg("payment_value_total").alias("avg_order_value"),
            F.avg("max_installments").alias("avg_installments"),
        )
        .orderBy("orders_count", ascending=False)
    )

    return payment


# ---------- WRITE GOLD TABLE(S) ----------


def write_gold_table(df: DataFrame, filename: str) -> Path:
    """
    Write a gold table as Parquet via Pandas + PyArrow to avoid
    Windows Hadoop native issues.
    """

    output_path: Path = GOLD_DIR / filename
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    pdf.to_parquet(
        output_path,
        index=False,
        engine="pyarrow",
        coerce_timestamps="us",
        allow_truncated_timestamps=True,
    )

    print(f"wrote gold table '{filename}' to {output_path}")
    return output_path


# ---------- MAIN ENTRYPOINT ----------


def main():
    silver_df = read_silver_orders()

    daily_df = compute_daily_orders(silver_df)
    state_df = compute_state_orders(silver_df)
    payment_df = compute_payment_type_orders(silver_df)

    write_gold_table(daily_df, "daily_orders.parquet")
    write_gold_table(state_df, "state_orders.parquet")
    write_gold_table(payment_df, "payment_type_orders.parquet")


if __name__ == "__main__":
    main()

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_timestamp

from src.spark_session import get_spark
from src.config import DATA_RAW, BRONZE_DIR


def read_orders_raw() -> DataFrame:
    spark = get_spark("bronze_orders_read")
    path = str(DATA_RAW / "olist_orders_dataset.csv")
    df = (
        spark.read
        .option("header", True)
        .csv(path)
    )
    return df


def transform_orders_bronze(df: DataFrame) -> DataFrame:
    """
    basic cleanup:
    - gerekli id'lerde null’ları at
    - tarih kolonlarını timestamp’e çevir
    """

    df2 = df.dropna(subset=["order_id", "customer_id"])

    # tarih kolonları
    date_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for c in date_cols:
        df2 = df2.withColumn(c, to_timestamp(col(c)))

    return df2


def write_orders_bronze(df: DataFrame) -> None:
    import pandas as pd

    output_path = BRONZE_DIR / "orders.parquet"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()

    pdf.to_parquet(
        output_path,
        index=False,
        engine="pyarrow",
        coerce_timestamps="us",           # nanodan microya çevir
        allow_truncated_timestamps=True,  # gerekirse truncate et
    )

    print(f"wrote bronze orders to {output_path}")




def main():
    raw_df = read_orders_raw()
    bronze_df = transform_orders_bronze(raw_df)
    write_orders_bronze(bronze_df)


if __name__ == "__main__":
    main()

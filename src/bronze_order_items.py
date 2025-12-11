from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from src.spark_session import get_spark
from src.config import DATA_RAW, BRONZE_DIR


def read_order_items_raw() -> DataFrame:
    spark = get_spark("bronze_order_items_read")
    path = str(DATA_RAW / "olist_order_items_dataset.csv")
    df = (
        spark.read
        .option("header", True)
        .csv(path)
    )
    return df


def transform_order_items_bronze(df: DataFrame) -> DataFrame:

    df2 = df.dropna(
        subset=["order_id", "order_item_id", "product_id", "seller_id"]
    )

    df2 = (
        df2
        .withColumn("order_item_id", col("order_item_id").cast("int"))
        .withColumn("price", col("price").cast("double"))
        .withColumn("freight_value", col("freight_value").cast("double"))
    )

    return df2


def write_order_items_bronze(df: DataFrame) -> None:
    """
    spark -> pandas -> parquet (pyarrow)
    """
    import pandas as pd

    output_path = BRONZE_DIR / "order_items.parquet"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    pdf.to_parquet(output_path, index=False)

    print(f"wrote bronze order_items to {output_path}")


def main():
    raw_df = read_order_items_raw()
    bronze_df = transform_order_items_bronze(raw_df)
    write_order_items_bronze(bronze_df)


if __name__ == "__main__":
    main()

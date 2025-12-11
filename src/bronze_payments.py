from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lower

from src.spark_session import get_spark
from src.config import DATA_RAW, BRONZE_DIR


def read_payments_raw() -> DataFrame:
    spark = get_spark("bronze_order_payments_read")
    path = str(DATA_RAW / "olist_order_payments_dataset.csv")
    df = (
        spark.read
        .option("header", True)
        .csv(path)
    )
    return df


def transform_payments_bronze(df: DataFrame) -> DataFrame:
    """
    basic cleanup for payments:
    - order_id null olanları at
    - numeric kolonları type cast
    - payment_type lowercase
    """

    df2 = df.dropna(subset=["order_id"])

    df2 = (
        df2
        .withColumn("payment_sequential", col("payment_sequential").cast("int"))
        .withColumn("payment_installments", col("payment_installments").cast("int"))
        .withColumn("payment_value", col("payment_value").cast("double"))
        .withColumn("payment_type", lower(col("payment_type")))
    )

    return df2


def write_payments_bronze(df: DataFrame) -> None:
    """
    spark -> pandas -> parquet
    """
    import pandas as pd

    output_path = BRONZE_DIR / "payments.parquet"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    pdf.to_parquet(output_path, index=False)

    print(f"wrote bronze payments to {output_path}")


def main():
    raw_df = read_payments_raw()
    bronze_df = transform_payments_bronze(raw_df)
    write_payments_bronze(bronze_df)


if __name__ == "__main__":
    main()

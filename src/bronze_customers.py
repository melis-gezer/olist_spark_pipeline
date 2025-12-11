from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from src.spark_session import get_spark
from src.config import DATA_RAW, BRONZE_DIR



def read_customers_raw() -> DataFrame:
    spark = get_spark("bronze_customers_read")
    path = str(DATA_RAW / "olist_customers_dataset.csv")
    df = (
        spark.read
        .option("header", True)
        .csv(path)
    )
    return df


def transform_customers_bronze(df: DataFrame) -> DataFrame:

    df2 = (
        df.dropna(subset=["customer_id", "customer_unique_id"])
          .withColumnRenamed("customer_zip_code_prefix", "customer_zip_prefix")
          .withColumn("customer_zip_prefix", col("customer_zip_prefix").cast("int"))
    )
    return df2


def write_customers_bronze(df: DataFrame) -> None:
    output_path = BRONZE_DIR / "customers.parquet"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()

    pdf.to_parquet(output_path, index=False)

    print(f"wrote bronze customers to {output_path}")




def main():
    raw_df = read_customers_raw()
    bronze_df = transform_customers_bronze(raw_df)
    write_customers_bronze(bronze_df)


if __name__ == "__main__":
    main()

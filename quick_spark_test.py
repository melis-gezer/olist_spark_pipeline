from src.spark_session import get_spark


def main():
    spark = get_spark("quick_test")
    df = spark.range(10)
    df.show()


if __name__ == "__main__":
    main()

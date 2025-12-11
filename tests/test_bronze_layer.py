import sys
import subprocess
from pathlib import Path

from src.config import BRONZE_DIR
from src.spark_session import get_spark


def run_module(module_name: str) -> None:
    """Helper: run a module like `python -m module_name`."""
    subprocess.run([sys.executable, "-m", module_name], check=True)


def test_bronze_customers_pipeline_creates_parquet():
    # 1) bronze_customers modulünü gerçek hayatta nasıl çalıştırıyorsak öyle çalıştır
    run_module("src.bronze_customers")

    # 2) çıktıyı kontrol et
    path = BRONZE_DIR / "customers.parquet"
    assert path.exists(), f"expected {path} to exist"

    spark = get_spark("test_bronze_customers")
    df = spark.read.parquet(str(path))

    # 3) temel sanity check
    assert df.count() > 0

    expected_cols = {
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
    }
    assert expected_cols.issubset(set(df.columns))

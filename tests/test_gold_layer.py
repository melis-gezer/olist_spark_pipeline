import sys
import subprocess

from src.config import GOLD_DIR
from src.spark_session import get_spark


def run_module(module_name: str) -> None:
    subprocess.run([sys.executable, "-m", module_name], check=True)


def test_gold_tables_exist_and_have_rows():
    # 1) gold kpis modulünü çalıştır
    run_module("src.gold_kpis")

    spark = get_spark("test_gold_tables")

    daily_path = GOLD_DIR / "daily_orders.parquet"
    state_path = GOLD_DIR / "state_orders.parquet"
    pay_path = GOLD_DIR / "payment_type_orders.parquet"

    for path in (daily_path, state_path, pay_path):
        assert path.exists(), f"expected {path} to exist"
        df = spark.read.parquet(str(path))
        assert df.count() > 0

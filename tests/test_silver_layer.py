# tests/test_silver_layer.py
from importlib import import_module

from src.config import SILVER_DIR
from src.spark_session import get_spark


def run_module(module_name: str):
    """Helper: src.bronze_customers gibi bir modülü import ederek çalıştır."""
    import_module(module_name)


def test_silver_orders_enriched_creates_parquet():
    # 1) bronze step'leri çalıştır
    run_module("src.bronze_customers")
    run_module("src.bronze_orders")
    run_module("src.bronze_order_items")
    run_module("src.bronze_payments")

    # 2) silver core'u çalıştır
    run_module("src.silver_core")

    path = SILVER_DIR / "orders_enriched.parquet"
    assert path.exists()

    spark = get_spark("test_silver_orders_enriched")
    df = spark.read.parquet(str(path))

    # dataframe boş olmasın
    assert df.count() > 0

    # kritik kolonlar – revenue değil, order_gross_value kullanıyoruz
    expected_cols = {
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_gross_value",
    }

    assert expected_cols.issubset(set(df.columns))

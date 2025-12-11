"""
Simple local runner to execute the full Olist Spark pipeline
in the correct order: bronze -> silver -> gold.

You can run this from the project root with:
    python scripts/run_pipeline.py
"""

from datetime import datetime

# bronze
from src.bronze_customers import main as bronze_customers_main
from src.bronze_orders import main as bronze_orders_main
from src.bronze_order_items import main as bronze_order_items_main
from src.bronze_payments import main as bronze_payments_main

# silver
from src.silver_core import main as silver_core_main

# gold
from src.gold_kpis import main as gold_kpis_main


def log(msg: str) -> None:
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {msg}")


def run_bronze() -> None:
    log("=== BRONZE LAYER START ===")
    bronze_customers_main()
    bronze_orders_main()
    bronze_order_items_main()
    bronze_payments_main()
    log("=== BRONZE LAYER DONE ===")


def run_silver() -> None:
    log("=== SILVER LAYER START ===")
    silver_core_main()
    log("=== SILVER LAYER DONE ===")


def run_gold() -> None:
    log("=== GOLD LAYER START ===")
    gold_kpis_main()
    log("=== GOLD LAYER DONE ===")


def main() -> None:
    log("Starting full Olist Spark pipeline (bronze -> silver -> gold)")

    run_bronze()
    run_silver()
    run_gold()


if __name__ == "__main__":
    main()

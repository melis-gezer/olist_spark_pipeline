from datetime import datetime, timedelta
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))


from src.bronze_customers import main as bronze_customers_main
from src.bronze_orders import main as bronze_orders_main
from src.bronze_order_items import main as bronze_order_items_main
from src.bronze_payments import main as bronze_payments_main
from src.silver_core import main as silver_core_main
from src.gold_kpis import main as gold_kpis_main


default_args = {
    "owner": "melis",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="olist_spark_medallion_pipeline",
    description="Bronze -> Silver -> Gold Spark medallion pipeline for Olist dataset",
    default_args=default_args,
    schedule_interval="@daily",  # istersen sonra @once ya da None yaparsın
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["olist", "spark", "medallion", "portfolio"],
) as dag:


    bronze_customers_task = PythonOperator(
        task_id="bronze_customers",
        python_callable=bronze_customers_main,
    )

    bronze_orders_task = PythonOperator(
        task_id="bronze_orders",
        python_callable=bronze_orders_main,
    )

    bronze_order_items_task = PythonOperator(
        task_id="bronze_order_items",
        python_callable=bronze_order_items_main,
    )

    bronze_payments_task = PythonOperator(
        task_id="bronze_payments",
        python_callable=bronze_payments_main,
    )


    bronze_all_done = [
        bronze_customers_task,
        bronze_orders_task,
        bronze_order_items_task,
        bronze_payments_task,
    ]


    silver_core_task = PythonOperator(
        task_id="silver_core",
        python_callable=silver_core_main,
    )


    gold_kpis_task = PythonOperator(
        task_id="gold_kpis",
        python_callable=gold_kpis_main,
    )

    # ---------------- DEPENDENCY GRAPH ---------------- #
    # bronze -> silver -> gold
    bronze_all_done >> silver_core_task >> gold_kpis_task

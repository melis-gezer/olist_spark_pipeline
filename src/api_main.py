# src/api_main.py
from fastapi import FastAPI
from src.spark_session import get_spark
from src.config import GOLD_DIR
from pathlib import Path
import math

app = FastAPI(title="olist spark pipeline api")

def _clean_numbers(record: dict) -> dict:
    """
    json'un sevmediği NaN / +/-inf değerleri None'a çevir.
    """
    cleaned = {}
    for k, v in record.items():
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            cleaned[k] = None
        else:
            cleaned[k] = v
    return cleaned


@app.get("/kpis/daily")
def get_daily_kpis():
    spark = get_spark("api_daily_kpis")
    path = str(GOLD_DIR / "daily_kpis.parquet")

    df = spark.read.parquet(path)

    rows = [row.asDict() for row in df.collect()]
    cleaned_rows = [_clean_numbers(r) for r in rows]

    return cleaned_rows


@app.get("/health")
def health():
    return {"status": "ok"}

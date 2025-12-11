from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_RAW = BASE_DIR / "data" / "raw"
DATA_PROCESSED = BASE_DIR / "data" / "processed"

BRONZE_DIR = DATA_PROCESSED / "bronze"
SILVER_DIR = DATA_PROCESSED / "silver"
GOLD_DIR = DATA_PROCESSED / "gold"

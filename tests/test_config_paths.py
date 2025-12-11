from src.config import DATA_RAW, BRONZE_DIR, SILVER_DIR, GOLD_DIR


def test_data_directories_exist():
    assert DATA_RAW.exists()
    assert BRONZE_DIR.exists()
    assert SILVER_DIR.exists()
    assert GOLD_DIR.exists()

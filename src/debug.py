from src.config import BRONZE_DIR
import pandas as pd

def main():
    for name in ["customers", "orders", "order_items", "payments"]:
        path = BRONZE_DIR / f"{name}.parquet"
        df = pd.read_parquet(path)
        print(f"\n=== {name} ===")
        print(df.head())
        print("shape:", df.shape)

if __name__ == "__main__":
    main()

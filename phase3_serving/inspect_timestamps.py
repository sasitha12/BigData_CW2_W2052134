from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq

raw_path = Path("data/raw/warehouse_iot_dataset.csv")
silver_path = Path("data/processed/silver_delta/category=W1")

raw = pd.read_csv(raw_path)
raw["Timestamp"] = pd.to_datetime(raw["Timestamp"], errors="coerce")

print("ORIGINAL RAW CSV")
print("=" * 55)
print("Rows:", len(raw))
print("First timestamp:", raw["Timestamp"].min())
print("Last timestamp:", raw["Timestamp"].max())
print("First 5 timestamps:")
print(raw["Timestamp"].head().to_string(index=False))

parquet_file = next(silver_path.glob("*.parquet"))
silver = pq.read_table(parquet_file).to_pandas()

print("\nSILVER PARQUET — W1")
print("=" * 55)
print("First event_timestamp:", silver["event_timestamp"].min())
print("Last event_timestamp:", silver["event_timestamp"].max())
print("First 5 event timestamps:")
print(silver["event_timestamp"].head().to_string(index=False))

print("\nTIMEZONE DIAGNOSTIC")
print("=" * 55)
print("Raw timestamp dtype:", raw["Timestamp"].dtype)
print("Silver timestamp dtype:", silver["event_timestamp"].dtype)
print("First raw timestamp:", raw["Timestamp"].iloc[0])
print("First Silver timestamp:", silver["event_timestamp"].iloc[0])

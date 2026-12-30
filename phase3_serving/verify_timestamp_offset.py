from pathlib import Path
import pandas as pd
import pyarrow.dataset as ds
import json

root = Path("data/processed/silver_delta")
log = root / "_delta_log" / "00000000000000000000.json"

# Identify active Silver Parquet files from the Delta transaction log
active_files = []

with log.open("r", encoding="utf-8") as f:
    for line in f:
        action = json.loads(line)
        if "add" in action:
            active_files.append(root / action["add"]["path"])

# Read all active Silver records
silver = ds.dataset(
    [str(p) for p in active_files],
    format="parquet",
    partitioning="hive"
).to_table().to_pandas()

# Read original raw dataset
raw = pd.read_csv("data/raw/warehouse_iot_dataset.csv")

# Create matching one-based row numbers
raw["source_row_number"] = range(1, len(raw) + 1)

# Parse timestamps
raw["Timestamp"] = pd.to_datetime(raw["Timestamp"], errors="coerce")
silver["Timestamp"] = pd.to_datetime(silver["Timestamp"], errors="coerce")
silver["event_timestamp"] = pd.to_datetime(
    silver["event_timestamp"], errors="coerce"
)

# Match records using source_row_number
merged = raw[
    ["source_row_number", "Timestamp"]
].merge(
    silver[
        ["source_row_number", "Timestamp", "event_timestamp"]
    ],
    on="source_row_number",
    how="inner",
    suffixes=("_raw", "_silver"),
    validate="one_to_one"
)

# Calculate both timestamp differences
merged["raw_vs_silver_timestamp_hours"] = (
    merged["Timestamp_raw"] - merged["Timestamp_silver"]
).dt.total_seconds() / 3600

merged["raw_vs_event_timestamp_hours"] = (
    merged["Timestamp_raw"] - merged["event_timestamp"]
).dt.total_seconds() / 3600

print("CORRECTED TIMESTAMP COMPARISON")
print("=" * 60)

print("Raw records:", len(raw))
print("Silver records:", len(silver))
print("Matched records:", len(merged))
print("Unique matched source row numbers:",
      merged["source_row_number"].nunique())

print("\nRAW vs SILVER Timestamp")
print(merged["raw_vs_silver_timestamp_hours"].value_counts(dropna=False).to_string())

print("\nRAW vs SILVER event_timestamp")
print(merged["raw_vs_event_timestamp_hours"].value_counts(dropna=False).to_string())

print("\nTimestamp ranges")
print("Raw:",
      raw["Timestamp"].min(), "to", raw["Timestamp"].max())
print("Silver Timestamp:",
      silver["Timestamp"].min(), "to", silver["Timestamp"].max())
print("Silver event_timestamp:",
      silver["event_timestamp"].min(), "to",
      silver["event_timestamp"].max())

print("\nFirst five matched records")
print(
    merged[
        [
            "source_row_number",
            "Timestamp_raw",
            "Timestamp_silver",
            "event_timestamp",
            "raw_vs_silver_timestamp_hours",
            "raw_vs_event_timestamp_hours"
        ]
    ].head().to_string(index=False)
)

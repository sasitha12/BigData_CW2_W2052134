
from pathlib import Path
import json
import pandas as pd
import pyarrow.dataset as ds


# Paths

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SILVER_PATH = PROJECT_ROOT / "data" / "processed" / "silver_delta"
RAW_CSV = PROJECT_ROOT / "data" / "raw" / "warehouse_iot_dataset.csv"

OUTPUT_DIR = PROJECT_ROOT / "data" / "curated"
OUTPUT_CSV = OUTPUT_DIR / "warehouse_silver.csv"

DELTA_LOG = SILVER_PATH / "_delta_log" / "00000000000000000000.json"


# 1. Check source files

print("=" * 65)
print("PHASE 3 - SILVER SERVING DATA EXPORT")
print("=" * 65)

for path in [SILVER_PATH, RAW_CSV, DELTA_LOG]:
    if not path.exists():
        raise FileNotFoundError(f"Required source not found: {path}")

if OUTPUT_CSV.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT_CSV}\n"
        "Review the existing file before deciding whether to replace it."
    )


# 2. Identify active Silver Parquet files from Delta log

active_files = []

with DELTA_LOG.open("r", encoding="utf-8") as file:
    for line in file:
        action = json.loads(line)

        if "add" in action:
            active_files.append(
                SILVER_PATH / action["add"]["path"]
            )

if not active_files:
    raise ValueError("No active Silver Parquet files found.")

print("\nActive Silver Parquet files:", len(active_files))


# 3. Read Silver using PyArrow

silver = ds.dataset(
    [str(path) for path in active_files],
    format="parquet",
    partitioning="hive"
).to_table().to_pandas()

print("Silver records:", len(silver))


# 4. Read original CSV timestamps

raw = pd.read_csv(
    RAW_CSV,
    dtype={"Timestamp": "string"}
)

raw["source_row_number"] = range(1, len(raw) + 1)

# Match original timestamps to Silver using source row number.
merged = silver.merge(
    raw[["source_row_number", "Timestamp"]].rename(
        columns={"Timestamp": "original_timestamp"}
    ),
    on="source_row_number",
    how="inner",
    validate="one_to_one"
)

if len(merged) != len(silver) or len(merged) != len(raw):
    raise ValueError(
        "Record matching failed. "
        f"Silver={len(silver)}, Raw={len(raw)}, Matched={len(merged)}"
    )


# 5. Reconstruct original event timestamps

original_timestamps = pd.to_datetime(
    merged["original_timestamp"],
    format="%Y-%m-%d %H:%M:%S",
    errors="raise"
)

# Preserve original local clock time.
# No UTC conversion or timezone shift is applied.
merged["event_timestamp"] = (
    original_timestamps.dt.strftime("%Y-%m-%dT%H:%M:%S")
)


# 6. Select official serving fields

required_columns = [
    "record_id",
    "product_id",
    "category",
    "Section_ID",
    "primary_metric",
    "secondary_metric",
    "target_label",
    "event_timestamp",
    "summary_context"
]

missing_columns = [
    column for column in required_columns
    if column not in merged.columns
]

if missing_columns:
    raise ValueError(
        f"Missing required Silver fields: {missing_columns}"
    )

export_df = merged[required_columns].copy()


# 7. Validate export

print("\nEXPORT VALIDATION")
print("-" * 65)

print("Record count:", len(export_df))
print("Column count:", len(export_df.columns))
print("Duplicate record IDs:", export_df["record_id"].duplicated().sum())
print("Null values per column:")
print(export_df.isnull().sum().to_string())

if len(export_df) != 2500:
    raise ValueError("Expected exactly 2,500 records.")

if export_df["record_id"].duplicated().any():
    raise ValueError("Duplicate record IDs detected.")

if export_df.isnull().any().any():
    raise ValueError("Null values detected in serving export.")

# Verify the reconstructed timestamps against the raw source.
if not (
    export_df["event_timestamp"].reset_index(drop=True)
    ==
    original_timestamps.dt.strftime("%Y-%m-%dT%H:%M:%S")
    .reset_index(drop=True)
).all():
    raise ValueError("Original timestamp verification failed.")


# 8. Partition distribution and cardinality

print("\nWAREHOUSE DISTRIBUTION")
print("-" * 65)

print(export_df["category"].value_counts().sort_index().to_string())

print("\nDistinct product IDs:", export_df["product_id"].nunique())
print("Distinct warehouse categories:", export_df["category"].nunique())


# 9. Save single CSV


OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

export_df.to_csv(
    OUTPUT_CSV,
    index=False,
    encoding="utf-8"
)

print("\nEXPORT COMPLETED")
print("-" * 65)
print("Output:", OUTPUT_CSV)
print("File size (KB):", round(OUTPUT_CSV.stat().st_size / 1024, 2))


# 10. Read back and verify saved CSV

check = pd.read_csv(OUTPUT_CSV)

if len(check) != 2500:
    raise ValueError("Saved CSV record count verification failed.")

if list(check.columns) != required_columns:
    raise ValueError("Saved CSV column order verification failed.")

print("Saved CSV records:", len(check))
print("Saved CSV columns:", len(check.columns))
print("Read-back verification: PASSED")

print("\nFIRST FIVE RECORDS")
print(check.head().to_string(index=False))

print("\n" + "=" * 65)
print("ALL LOCAL EXPORT CHECKS PASSED")
print("=" * 65)

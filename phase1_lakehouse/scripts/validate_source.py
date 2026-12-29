from pathlib import Path
import pandas as pd
import json

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_FILE = (
    PROJECT_ROOT / "data" / "raw" / "warehouse_iot_dataset.csv"
)

OUTPUT_DIR = PROJECT_ROOT / "phase1_lakehouse" / "logs"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Expected source schema
EXPECTED_COLUMNS = [
    "Timestamp",
    "Warehouse_ID",
    "Section_ID",
    "Shelf_ID",
    "Product_ID",
    "RFID_Tag_ID",
    "Current_Stock_Level",
    "Stock_Capacity",
    "Temperature_C",
    "Humidity_%",
    "Order_ID",
    "Order_Quantity",
    "Order_Fulfillment_Time_sec",
    "Picking_Route_ID",
    "Agent_ID",
    "Transport_Delay_sec",
    "Actual_Demand",
    "Target"
]

NUMERIC_COLUMNS = [
    "Current_Stock_Level",
    "Stock_Capacity",
    "Temperature_C",
    "Humidity_%",
    "Order_Quantity",
    "Order_Fulfillment_Time_sec",
    "Transport_Delay_sec",
    "Actual_Demand",
    "Target"
]

# Load original dataset
if not SOURCE_FILE.exists():
    raise FileNotFoundError(
        f"Source dataset not found: {SOURCE_FILE}"
    )

df = pd.read_csv(SOURCE_FILE)

missing_columns = [
    col for col in EXPECTED_COLUMNS
    if col not in df.columns
]

extra_columns = [
    col for col in df.columns
    if col not in EXPECTED_COLUMNS
]

# Basic validation checks
results = {
    "source_file": SOURCE_FILE.name,
    "file_size_bytes": SOURCE_FILE.stat().st_size,
    "row_count": int(len(df)),
    "column_count": int(len(df.columns)),
    "columns_match_expected": (
        df.columns.tolist() == EXPECTED_COLUMNS
    ),
    "missing_expected_columns": missing_columns,
    "unexpected_columns": extra_columns,
    "missing_values_total": int(df.isna().sum().sum()),
    "duplicate_rows": int(df.duplicated().sum())
}

# Product identifier validation
if "Product_ID" in df.columns:
    results["unique_products"] = int(
        df["Product_ID"].nunique()
    )

    results["repeated_product_id_observations"] = int(
        df["Product_ID"].duplicated().sum()
    )

# Timestamp validation
if "Timestamp" in df.columns:
    parsed_timestamps = pd.to_datetime(
        df["Timestamp"],
        errors="coerce"
    )

    results["timestamp_parse_failures"] = int(
        parsed_timestamps.isna().sum()
    )

# Numeric conversion validation
numeric_invalid_counts = {}

for column in NUMERIC_COLUMNS:
    if column in df.columns:
        converted = pd.to_numeric(
            df[column],
            errors="coerce"
        )

        numeric_invalid_counts[column] = int(
            (df[column].notna() & converted.isna()).sum()
        )

results["numeric_conversion_failures"] = (
    numeric_invalid_counts
)

# Target validation
if "Target" in df.columns:
    target_values = sorted(
        df["Target"].dropna().unique().tolist()
    )

    invalid_target_count = int(
        (~df["Target"].isin([0, 1])).sum()
    )

    results["target_values"] = target_values
    results["invalid_target_records"] = (
        invalid_target_count
    )

# Stock and capacity validation
if {
    "Current_Stock_Level",
    "Stock_Capacity"
}.issubset(df.columns):

    stock = pd.to_numeric(
        df["Current_Stock_Level"],
        errors="coerce"
    )

    capacity = pd.to_numeric(
        df["Stock_Capacity"],
        errors="coerce"
    )

    results["negative_stock_records"] = int(
        (stock < 0).sum()
    )

    results["non_positive_capacity_records"] = int(
        (capacity <= 0).sum()
    )

    over_capacity = (
        (capacity > 0) & (stock > capacity)
    )

    results["over_capacity_records"] = int(
        over_capacity.sum()
    )

    results["over_capacity_percentage"] = round(
        float(over_capacity.sum() / len(df) * 100),
        2
    ) if len(df) > 0 else 0.0

# Overall validation status
critical_checks = {
    "columns_match_expected": results[
        "columns_match_expected"
    ],
    "no_missing_values": (
        results["missing_values_total"] == 0
    ),
    "no_duplicate_rows": (
        results["duplicate_rows"] == 0
    )
}

if "timestamp_parse_failures" in results:
    critical_checks["valid_timestamps"] = (
        results["timestamp_parse_failures"] == 0
    )

if "invalid_target_records" in results:
    critical_checks["valid_target_labels"] = (
        results["invalid_target_records"] == 0
    )

if "negative_stock_records" in results:
    critical_checks["non_negative_stock"] = (
        results["negative_stock_records"] == 0
    )

if "non_positive_capacity_records" in results:
    critical_checks["positive_capacity"] = (
        results["non_positive_capacity_records"] == 0
    )

critical_checks["valid_numeric_values"] = (
    sum(numeric_invalid_counts.values()) == 0
)

results["validation_checks"] = critical_checks

results["overall_status"] = (
    "PASS" if all(critical_checks.values()) else "REVIEW"
)

# Display validation results
print("SOURCE DATA VALIDATION")
print("=" * 50)

for key, value in results.items():
    print(f"{key}: {value}")

# Save validation report
report_file = OUTPUT_DIR / "source_validation.json"

with open(report_file, "w", encoding="utf-8") as file:
    json.dump(results, file, indent=4)

print("\nValidation report saved to:")
print(report_file)

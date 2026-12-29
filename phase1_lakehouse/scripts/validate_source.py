
from pathlib import Path
import pandas as pd
import json

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SOURCE_FILE = PROJECT_ROOT / "data" / "raw" / "warehouse_iot_dataset.csv"
OUTPUT_DIR = PROJECT_ROOT / "phase1_lakehouse" / "logs"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Expected native source columns from the coursework brief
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

# Load the original dataset without modifying it
df = pd.read_csv(SOURCE_FILE)

# Validation checks
results = {
    "source_file": SOURCE_FILE.name,
    "row_count": int(len(df)),
    "column_count": int(len(df.columns)),
    "columns_match_expected": df.columns.tolist() == EXPECTED_COLUMNS,
    "missing_values_total": int(df.isna().sum().sum()),
    "duplicate_rows": int(df.duplicated().sum()),
    "duplicate_product_ids": int(df["Product_ID"].duplicated().sum()),
    "unique_products": int(df["Product_ID"].nunique()),
    "target_values": sorted(df["Target"].dropna().unique().tolist()),
    "timestamp_parse_failures": int(
        pd.to_datetime(df["Timestamp"], errors="coerce").isna().sum()
    ),
    "negative_stock_records": int((df["Current_Stock_Level"] < 0).sum()),
    "non_positive_capacity_records": int((df["Stock_Capacity"] <= 0).sum())
}

# Display results
print("SOURCE DATA VALIDATION")
print("=" * 45)

for key, value in results.items():
    print(f"{key}: {value}")

# Save reproducible validation report
report_file = OUTPUT_DIR / "source_validation.json"

with open(report_file, "w", encoding="utf-8") as file:
    json.dump(results, file, indent=4)

print("\nValidation report saved to:")
print(report_file)
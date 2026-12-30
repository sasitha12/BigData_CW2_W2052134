from pathlib import Path
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import json

root = Path("data/processed/silver_delta")
log = root / "_delta_log" / "00000000000000000000.json"

active_files = []

with log.open("r", encoding="utf-8") as f:
    for line in f:
        action = json.loads(line)
        if "add" in action:
            active_files.append(root / action["add"]["path"])

print("ACTIVE PARQUET FILE SCHEMAS")
print("=" * 60)

for file_path in active_files:
    print("\nFile:", file_path)
    schema = pq.read_schema(file_path)

    for field in schema:
        if field.name in ["Timestamp", "event_timestamp"]:
            print(field)

print("\nCOMBINED SILVER SCHEMA")
print("=" * 60)

table = ds.dataset(
    [str(p) for p in active_files],
    format="parquet",
    partitioning="hive"
).to_table()

print("Timestamp type:", table.schema.field("Timestamp").type)
print("event_timestamp type:", table.schema.field("event_timestamp").type)

print("\nFIRST FIVE STORED VALUES")
print(
    table.select(["Timestamp", "event_timestamp"])
    .slice(0, 5)
    .to_pandas()
    .to_string(index=False)
)

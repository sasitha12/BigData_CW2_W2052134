import json
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds

PROJECT_ROOT = Path(__file__).resolve().parents[1]

def inspect_delta_table(table_name):
    root = PROJECT_ROOT / "data" / "processed" / table_name
    log_file = root / "_delta_log" / "00000000000000000000.json"

    print(f"\n{'=' * 65}")
    print(f"TABLE: {table_name}")
    print(f"{'=' * 65}")

    if not log_file.exists():
        raise FileNotFoundError(f"Delta transaction log not found: {log_file}")

    active_files = []

    with log_file.open("r", encoding="utf-8") as f:
        for line in f:
            action = json.loads(line)
            if "add" in action:
                active_files.append(action["add"]["path"])

    print(f"Active files recorded in Delta log: {len(active_files)}")

    if not active_files:
        raise ValueError("No active Parquet files found in Delta log.")

    parquet_files = [root / relative_path for relative_path in active_files]

    for file_path in parquet_files:
        if not file_path.exists():
            raise FileNotFoundError(f"Active Parquet file missing: {file_path}")
        print(f"Verified file: {file_path.name}")

    dataset = ds.dataset(
        [str(path) for path in parquet_files],
        format="parquet",
        partitioning="hive"
    )

    table = dataset.to_table()

    print("\nSchema:")
    print(table.schema)

    print(f"\nRecord count: {table.num_rows}")
    print(f"Column count: {table.num_columns}")

    if "category" in table.column_names:
        print("\nRecords by warehouse:")
        categories = table.column("category").to_pylist()
        counts = {}
        for category in categories:
            counts[category] = counts.get(category, 0) + 1
        for category, count in sorted(counts.items()):
            print(f"{category}: {count}")

    print("\nColumn names:")
    print(table.column_names)

    print("\nFirst 3 records:")
    print(table.slice(0, 3).to_pandas().to_string(index=False))

    return table


silver = inspect_delta_table("silver_delta")
rejects = inspect_delta_table("silver_delta_rejects")

print("\n" + "=" * 65)
print("FINAL VERIFICATION")
print("=" * 65)
print(f"Silver records: {silver.num_rows}")
print(f"Rejected records: {rejects.num_rows}")
print(f"Combined records: {silver.num_rows + rejects.num_rows}")


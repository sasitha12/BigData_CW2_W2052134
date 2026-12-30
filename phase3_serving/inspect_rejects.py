import json
from pathlib import Path
import pyarrow.parquet as pq

root = Path("data/processed/silver_delta_rejects")
log_file = root / "_delta_log" / "00000000000000000000.json"

print("REJECTS TRANSACTION LOG")
print("=" * 60)

with log_file.open("r", encoding="utf-8") as f:
    for line in f:
        print(json.dumps(json.loads(line), indent=2))

print("\nREJECTS PARQUET FILE")
print("=" * 60)

for file in root.glob("*.parquet"):
    print("File:", file.name)
    parquet = pq.ParquetFile(file)
    print("Rows:", parquet.metadata.num_rows)
    print("Columns:", parquet.schema.names)
    print(parquet.read().slice(0, 5).to_pandas().to_string(index=False))

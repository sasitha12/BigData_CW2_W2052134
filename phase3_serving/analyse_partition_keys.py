from pathlib import Path
import pandas as pd

project_root = Path(__file__).resolve().parent.parent
csv_path = project_root / "data" / "curated" / "warehouse_silver.csv"

if not csv_path.exists():
    raise FileNotFoundError(f"Serving CSV not found: {csv_path}")

df = pd.read_csv(csv_path)

required_columns = ["record_id", "product_id", "category"]

missing_columns = [col for col in required_columns if col not in df.columns]

if missing_columns:
    raise ValueError(f"Missing required columns: {missing_columns}")

if len(df) != 2500:
    raise ValueError(f"Expected 2500 records, but found {len(df)}")

sample = df.sample(n=1000, random_state=42)

print("PHASE 3 PARTITION KEY ANALYSIS")
print(f"Full dataset records: {len(df)}")
print(f"Sample records: {len(sample)}")
print()

for column in ["product_id", "category"]:
    counts = sample[column].value_counts()

    print(f"Partition key: /{column}")
    print(f"Logical partitions: {len(counts)}")
    print(f"Minimum documents per partition: {counts.min()}")
    print(f"Median documents per partition: {counts.median()}")
    print(f"Maximum documents per partition: {counts.max()}")
    print(
        f"Largest partition share: "
        f"{counts.max() / len(sample) * 100:.2f}%"
    )
    print("Distribution:")
    print(counts.sort_index().to_string())
    print()

print("PARTITION KEY ANALYSIS COMPLETED")

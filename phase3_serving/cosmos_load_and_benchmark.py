import os
import statistics
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
from dotenv import load_dotenv
from azure.cosmos import CosmosClient


ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

ENDPOINT = os.getenv("COSMOS_ENDPOINT")
KEY = os.getenv("COSMOS_KEY")
CSV_PATH = ROOT / os.getenv(
    "SILVER_CSV",
    "data/curated/warehouse_silver.csv"
)

ACCOUNT_NAME = "cw2whiot26q7m2"
DATABASE_NAME = "globalmart"
CONTAINER_NAME = "products"

SAMPLE_SIZE = 1000
RANDOM_SEED = 42
MAX_WORKERS = 16
BENCHMARK_RUNS = 5

REQUIRED_COLUMNS = [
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


def validate_configuration():
    if not ENDPOINT or not KEY:
        raise ValueError(
            "COSMOS_ENDPOINT or COSMOS_KEY is missing from the root .env file."
        )

    if not CSV_PATH.exists():
        raise FileNotFoundError(f"CSV file not found: {CSV_PATH}")

    print("Configuration validation: PASS")
    print(f"CSV file: {CSV_PATH}")
    print(f"Cosmos DB account: {ACCOUNT_NAME}")


def build_documents():
    df = pd.read_csv(CSV_PATH)

    missing = [column for column in REQUIRED_COLUMNS if column not in df.columns]

    if missing:
        raise ValueError(f"Missing required CSV columns: {missing}")

    if len(df) < SAMPLE_SIZE:
        raise ValueError(
            f"Expected at least {SAMPLE_SIZE} records, found {len(df)}."
        )

    if df[REQUIRED_COLUMNS].isnull().any().any():
        raise ValueError("Null values found in required serving columns.")

    sample = df.sample(
        n=SAMPLE_SIZE,
        random_state=RANDOM_SEED
    ).copy()

    if sample["record_id"].duplicated().any():
        raise ValueError("Duplicate record_id values found in sample.")

    documents = []

    for row in sample.to_dict(orient="records"):
        document = {
            "id": str(row["record_id"]),
            "record_id": str(row["record_id"]),
            "product_id": str(row["product_id"]),
            "category": str(row["category"]),
            "section_id": str(row["Section_ID"]),
            "primary_metric": float(row["primary_metric"]),
            "secondary_metric": float(row["secondary_metric"]),
            "target_label": int(row["target_label"]),
            "event_timestamp": str(row["event_timestamp"]),
            "summary_context": str(row["summary_context"]),
            "doc_type": "silver_record",
            "origin": "warehouse_iot_silver"
        }

        documents.append(document)

    print("\nDataset preparation")
    print(f"Original records: {len(df)}")
    print(f"Selected documents: {len(documents)}")
    print(f"Sampling seed: {RANDOM_SEED}")
    print(f"Unique product IDs: {sample['product_id'].nunique()}")

    return df, sample, documents


def describe_key(sample, column, partition_path):
    counts = sample[column].value_counts()

    print(f"\nPartition key: {partition_path}")
    print(f"Logical partitions: {len(counts)}")
    print(f"Minimum documents: {counts.min()}")
    print(f"Median documents: {counts.median()}")
    print(f"Maximum documents: {counts.max()}")
    print(
        f"Largest partition share: "
        f"{counts.max() / len(sample) * 100:.2f}%"
    )


def get_ru(headers):
    for key, value in headers.items():
        if key.lower() == "x-ms-request-charge":
            return float(value)

    return 0.0


def upsert_one(container, document):
    charges = []

    def response_hook(headers, response):
        charges.append(get_ru(headers))

    try:
        container.upsert_item(
            body=document,
            response_hook=response_hook
        )

        return {
            "success": True,
            "ru": sum(charges),
            "error": None
        }

    except Exception as exc:
        return {
            "success": False,
            "ru": sum(charges),
            "error": str(exc)
        }


def bulk_upsert(container, documents):
    print("\nStarting parallel bulk upsert...")

    successful = 0
    failed = 0
    total_ru = 0.0
    errors = []

    start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [
            executor.submit(upsert_one, container, document)
            for document in documents
        ]

        for future in as_completed(futures):
            result = future.result()
            total_ru += result["ru"]

            if result["success"]:
                successful += 1
            else:
                failed += 1
                errors.append(result["error"])

    elapsed = time.perf_counter() - start

    print("\nBulk upsert results")
    print(f"Successful: {successful}")
    print(f"Failed: {failed}")
    print(f"Total documents: {len(documents)}")
    print(f"Total request charge: {total_ru:.2f} RU")
    print(f"Average RU per successful document: "
          f"{total_ru / successful:.2f}" if successful else
          "Average RU per successful document: N/A")
    print(f"Elapsed time: {elapsed:.2f} seconds")

    if errors:
        print("\nFirst errors:")
        for error in errors[:5]:
            print(error)

    if failed:
        raise RuntimeError(
            f"Bulk upsert incomplete: {failed} documents failed."
        )

    return successful, total_ru


def run_measured_operation(operation):
    charges = []
    rows = 0

    def response_hook(headers, response):
        charges.append(get_ru(headers))

    result = operation(response_hook)
    rows = len(result)

    return sum(charges), rows


def benchmark(container, sample):
    test_document = sample.iloc[0]

    document_id = str(test_document["record_id"])
    product_id = str(test_document["product_id"])

    operations = {
        "Point read": lambda hook: [
            container.read_item(
                item=document_id,
                partition_key=product_id,
                response_hook=hook
            )
        ],

        "Single-partition projected query": lambda hook: list(
            container.query_items(
                query="""
                    SELECT c.id, c.product_id,
                           c.primary_metric, c.secondary_metric
                    FROM c
                    WHERE c.product_id = @product_id
                """,
                parameters=[
                    {"name": "@product_id", "value": product_id}
                ],
                partition_key=product_id,
                response_hook=hook
            )
        ),

        "Cross-partition query": lambda hook: list(
            container.query_items(
                query="""
                    SELECT c.id, c.product_id, c.secondary_metric
                    FROM c
                    WHERE c.secondary_metric > 400
                """,
                enable_cross_partition_query=True,
                response_hook=hook
            )
        )
    }

    results = []

    print("\nRU benchmark results")
    print(f"Measurements per operation: {BENCHMARK_RUNS}")

    for operation_name, operation in operations.items():
        ru_values = []
        row_values = []

        for _ in range(BENCHMARK_RUNS):
            ru, rows = run_measured_operation(operation)
            ru_values.append(ru)
            row_values.append(rows)

        median_ru = statistics.median(ru_values)
        median_rows = statistics.median(row_values)

        results.append({
            "operation": operation_name,
            "runs": BENCHMARK_RUNS,
            "median_ru": median_ru,
            "median_rows_returned": median_rows,
            "ru_per_returned_row": (
                median_ru / median_rows if median_rows else None
            )
        })

        print(
            f"{operation_name}: "
            f"Median RU={median_ru:.2f}, "
            f"Median rows={median_rows}"
        )

    return pd.DataFrame(results)


def main():
    validate_configuration()

    df, sample, documents = build_documents()

    describe_key(sample, "product_id", "/product_id")
    describe_key(sample, "category", "/category")

    client = CosmosClient(ENDPOINT, credential=KEY)

    database = client.get_database_client(DATABASE_NAME)
    container = database.get_container_client(CONTAINER_NAME)

    bulk_upsert(container, documents)

    benchmark_results = benchmark(container, sample)

    evidence_folder = ROOT / "evidence"
    evidence_folder.mkdir(parents=True, exist_ok=True)

    output_path = evidence_folder / "phase3_ru_benchmark.csv"
    benchmark_results.to_csv(output_path, index=False)

    print("\nBenchmark evidence saved:")
    print(output_path)

    print("\nAll loading and benchmarking steps completed successfully.")

    client.close()


if __name__ == "__main__":
    main()

"""
Phase 1 - Raw to Silver Mapping
Big Data Analytics Coursework 2
Track: EVEN - Warehouse IoT

Reproducible local implementation of the Bronze-to-Silver
transformation defined in the Phase 1 lakehouse notebook.

The script reads the original CSV, adds Bronze provenance metadata,
applies the standardised Silver mappings, separates rejected records,
and writes valid records to a partitioned Delta dataset.
"""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip


# ---------------------------------------------------------
# Dataset and provenance configuration
# ---------------------------------------------------------

SOURCE_FILE = "warehouse_iot_dataset.csv"
SOURCE_SYSTEM = "Kaggle"
SOURCE_DATASET = "Warehouse IoT Multi-Source Operations Data"
SOURCE_KAGGLE_SLUG = "warehouse-iot-multi-source-operations-data"
SOURCE_LICENCE = "CC0: Public Domain"

NATIVE_FIELDS = [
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
    "Target",
]


# ---------------------------------------------------------
# Spark session
# ---------------------------------------------------------

def create_spark_session():
    """Create a local Spark session configured for Delta Lake."""

    builder = (
        SparkSession.builder
        .appName("CW2_Raw_to_Silver_Mapping")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


# ---------------------------------------------------------
# Bronze metadata
# ---------------------------------------------------------

def add_bronze_metadata(raw_df):
    """Add the six provenance fields used by the Bronze layer."""

    return (
        raw_df
        .withColumn("ingest_timestamp", F.current_timestamp())
        .withColumn("source_file", F.lit(SOURCE_FILE))
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("source_dataset", F.lit(SOURCE_DATASET))
        .withColumn("source_kaggle_slug", F.lit(SOURCE_KAGGLE_SLUG))
        .withColumn("source_licence", F.lit(SOURCE_LICENCE))
    )


# ---------------------------------------------------------
# Raw-to-Silver transformation
# ---------------------------------------------------------

def transform_to_silver(bronze_df):
    """
    Apply the notebook's Silver mappings while preserving
    the original source attributes and Bronze metadata.
    """

    df = bronze_df.withColumnRenamed(
        "Product_ID",
        "Product_ID_original"
    )

    native_columns = [
        "Timestamp",
        "Warehouse_ID",
        "Section_ID",
        "Shelf_ID",
        "Product_ID_original",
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
        "Target",
    ]

    # Reproducible row ordering based on original source attributes.
    ordering_window = Window.orderBy(
        *[
            F.col(column).asc_nulls_first()
            for column in native_columns
        ]
    )

    df = (
        df
        .withColumn(
            "source_row_number",
            F.row_number().over(ordering_window)
        )
        .withColumn(
            "record_id",
            F.sha2(
                F.concat(
                    F.lit(SOURCE_FILE + "|"),
                    F.col("source_row_number").cast("string")
                ),
                256
            )
        )
    )

    # Standardised Silver contract fields.
    df = (
        df
        .withColumn(
            "product_id",
            F.trim(F.col("Product_ID_original").cast("string"))
        )
        .withColumn(
            "category",
            F.trim(F.col("Warehouse_ID").cast("string"))
        )
        .withColumn(
            "primary_metric",
            F.col("Current_Stock_Level").cast("double")
        )
        .withColumn(
            "secondary_metric",
            F.col("Order_Fulfillment_Time_sec").cast("double")
        )
        .withColumn(
            "target_label",
            F.col("Target").cast("int")
        )
        .withColumn(
            "event_timestamp",
            F.to_timestamp(
                F.col("Timestamp"),
                "yyyy-MM-dd HH:mm:ss"
            )
        )
        .withColumn(
            "scd_value",
            F.col("Current_Stock_Level").cast("double")
        )
        .withColumn(
            "summary_context",
            F.concat(
                F.lit("Warehouse "),
                F.col("Warehouse_ID"),
                F.lit(", section "),
                F.col("Section_ID"),
                F.lit(": stock level "),
                F.col("Current_Stock_Level"),
                F.lit(", capacity "),
                F.col("Stock_Capacity"),
                F.lit(", temperature "),
                F.col("Temperature_C"),
                F.lit(" C, humidity "),
                F.col("Humidity_%"),
                F.lit("%, transport delay "),
                F.col("Transport_Delay_sec"),
                F.lit(" seconds.")
            )
        )
    )

    # Additional typed numeric copies.
    numeric_mappings = {
        "Current_Stock_Level_num": ("Current_Stock_Level", "double"),
        "Stock_Capacity_num": ("Stock_Capacity", "double"),
        "Temperature_C_num": ("Temperature_C", "double"),
        "Humidity_num": ("Humidity_%", "double"),
        "Order_Quantity_num": ("Order_Quantity", "int"),
        "Order_Fulfillment_Time_sec_num": (
            "Order_Fulfillment_Time_sec", "double"
        ),
        "Transport_Delay_sec_num": ("Transport_Delay_sec", "double"),
        "Actual_Demand_num": ("Actual_Demand", "int"),
    }

    for new_column, (source_column, data_type) in numeric_mappings.items():
        df = df.withColumn(
            new_column,
            F.col(source_column).cast(data_type)
        )

    return df


# ---------------------------------------------------------
# Silver validation and rejection handling
# ---------------------------------------------------------

def validate_silver(silver_df):
    """Separate invalid records and remove duplicate valid record IDs."""

    required_columns = [
        "record_id",
        "product_id",
        "category",
        "primary_metric",
        "secondary_metric",
        "target_label",
        "event_timestamp",
        "summary_context",
        "scd_value",
    ]

    missing_columns = [
        column for column in required_columns
        if column not in silver_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required Silver columns: {missing_columns}"
        )

    invalid_condition = (
        F.col("record_id").isNull()
        | F.col("product_id").isNull()
        | (F.trim(F.col("product_id")) == "")
        | (~F.col("product_id").rlike(r"^P[0-9]+$"))
        | F.col("category").isNull()
        | (F.trim(F.col("category")) == "")
        | F.col("primary_metric").isNull()
        | F.col("secondary_metric").isNull()
        | F.col("target_label").isNull()
        | (~F.col("target_label").isin(0, 1))
        | F.col("event_timestamp").isNull()
        | F.col("scd_value").isNull()
    )

    rejected_df = (
        silver_df
        .filter(invalid_condition)
        .withColumn(
            "reject_reason",
            F.concat_ws(
                "; ",
                F.when(
                    F.col("record_id").isNull(),
                    F.lit("Missing record_id")
                ),
                F.when(
                    F.col("product_id").isNull()
                    | (F.trim(F.col("product_id")) == ""),
                    F.lit("Missing or empty product_id")
                ),
                F.when(
                    F.col("product_id").isNotNull()
                    & (F.trim(F.col("product_id")) != "")
                    & (~F.col("product_id").rlike(r"^P[0-9]+$")),
                    F.lit("Invalid product_id format")
                ),
                F.when(
                    F.col("category").isNull()
                    | (F.trim(F.col("category")) == ""),
                    F.lit("Missing category")
                ),
                F.when(
                    F.col("primary_metric").isNull(),
                    F.lit("Invalid primary_metric")
                ),
                F.when(
                    F.col("secondary_metric").isNull(),
                    F.lit("Invalid secondary_metric")
                ),
                F.when(
                    F.col("target_label").isNull()
                    | (~F.col("target_label").isin(0, 1)),
                    F.lit("Invalid target_label")
                ),
                F.when(
                    F.col("event_timestamp").isNull(),
                    F.lit("Invalid event_timestamp")
                ),
                F.when(
                    F.col("scd_value").isNull(),
                    F.lit("Invalid scd_value")
                )
            )
        )
    )

    valid_before_deduplication = silver_df.filter(
        ~invalid_condition
    )

    valid_df = valid_before_deduplication.dropDuplicates(
        ["record_id"]
    )

    return valid_df, rejected_df, valid_before_deduplication


# ---------------------------------------------------------
# Delta write verification
# ---------------------------------------------------------

def verify_delta_commit(output_path, expected_count):
    """
    Verify the Delta transaction log and physical Parquet files.

    This avoids relying solely on Spark read-back, which previously
    encountered a Windows Hadoop NativeIO error in this environment.
    """

    delta_log = output_path / "_delta_log"
    commit_file = delta_log / "00000000000000000000.json"

    if not commit_file.exists():
        raise RuntimeError(
            f"Delta transaction log not found: {commit_file}"
        )

    with commit_file.open("r", encoding="utf-8") as file:
        actions = [json.loads(line) for line in file if line.strip()]

    commit_info = next(
        (action["commitInfo"] for action in actions if "commitInfo" in action),
        None
    )

    if commit_info is None:
        raise RuntimeError("Delta commit information was not found.")

    operation_metrics = commit_info.get("operationMetrics", {})
    committed_rows = operation_metrics.get("numOutputRows")

    if committed_rows is None:
        raise RuntimeError(
            "Delta log does not contain numOutputRows; "
            "commit row count cannot be verified."
        )

    committed_rows = int(committed_rows)

    parquet_files = list(output_path.rglob("*.parquet"))
    total_bytes = sum(file.stat().st_size for file in parquet_files)

    if committed_rows != expected_count:
        raise RuntimeError(
            f"Delta committed {committed_rows} rows; "
            f"expected {expected_count}."
        )

    if not parquet_files:
        raise RuntimeError("No Parquet data files were created.")

    return committed_rows, len(parquet_files), total_bytes


# ---------------------------------------------------------
# Main execution
# ---------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Raw-to-Silver mapping for Warehouse IoT."
    )

    parser.add_argument(
        "--input",
        default="data/raw/warehouse_iot_dataset.csv",
        help="Path to the original CSV dataset."
    )

    parser.add_argument(
        "--output",
        default="data/processed/silver_delta",
        help="Local destination for the Silver Delta dataset."
    )

    args = parser.parse_args()

    input_path = Path(args.input)
    output_path = Path(args.output)
    rejects_path = Path(str(output_path).rstrip("/\\") + "_rejects")

    if not input_path.exists():
        raise FileNotFoundError(
            f"Input dataset not found: {input_path}"
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session()

    try:
        print("\n======================================")
        print("RAW-TO-SILVER MAPPING")
        print("======================================")

        print("\nReading original CSV dataset...")

        # Match the notebook's Bronze ingestion: preserve source
        # attributes as strings rather than inferring their types.
        raw_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(input_path))
        )

        missing_source_columns = [
            column for column in NATIVE_FIELDS
            if column not in raw_df.columns
        ]

        if missing_source_columns:
            raise ValueError(
                "Missing required source columns: "
                f"{missing_source_columns}"
            )

        raw_count = raw_df.count()

        print(f"Raw record count: {raw_count}")
        print(f"Raw source column count: {len(raw_df.columns)}")

        print("\nAdding Bronze provenance metadata...")

        bronze_df = add_bronze_metadata(raw_df)

        print(f"Bronze column count: {len(bronze_df.columns)}")

        print("\nApplying Silver transformations...")

        silver_prepared_df = transform_to_silver(bronze_df)

        prepared_count = silver_prepared_df.count()
        prepared_column_count = len(silver_prepared_df.columns)

        print(f"Prepared Silver records: {prepared_count}")
        print(f"Prepared Silver columns: {prepared_column_count}")

        if prepared_count != raw_count:
            raise ValueError(
                "Record count changed during Silver preparation."
            )

        if prepared_column_count != 42:
            raise ValueError(
                f"Expected 42 prepared columns; found "
                f"{prepared_column_count}."
            )

        print("\nValidating Silver records...")

        valid_df, rejected_df, valid_before_deduplication = (
            validate_silver(silver_prepared_df)
        )

        rejected_count = rejected_df.count()
        valid_count = valid_df.count()
        duplicate_count = (
            valid_before_deduplication.count() - valid_count
        )

        print(f"Rejected records: {rejected_count}")
        print(f"Valid records: {valid_count}")
        print(f"Duplicate valid record IDs removed: {duplicate_count}")

        # Display the standardised contract for inspection.
        contract_fields = [
            "record_id",
            "product_id",
            "category",
            "primary_metric",
            "secondary_metric",
            "target_label",
            "event_timestamp",
            "summary_context",
            "scd_value",
        ]

        print("\nStandardised Silver contract preview:")

        valid_df.select(*contract_fields).show(
            5,
            truncate=False
        )

        print("\nWriting rejected records to Delta...")

        (
            rejected_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(rejects_path))
        )

        print("\nWriting valid Silver records to partitioned Delta...")

        (
            valid_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("category")
            .save(str(output_path))
        )

        print("\nChecking the Silver Delta transaction...")

        committed_rows, parquet_count, total_bytes = verify_delta_commit(
            output_path,
            valid_count
        )

        print("\n======================================")
        print("RAW-TO-SILVER MAPPING COMPLETED")
        print("======================================")

        print(f"Input: {input_path}")
        print(f"Silver output: {output_path}")
        print(f"Rejects output: {rejects_path}")
        print(f"Original records: {raw_count}")
        print(f"Prepared Silver columns: {prepared_column_count}")
        print(f"Valid Silver records: {valid_count}")
        print(f"Rejected records: {rejected_count}")
        print(f"Duplicate valid IDs removed: {duplicate_count}")
        print(f"Delta committed records: {committed_rows}")
        print(f"Parquet data files: {parquet_count}")
        print(f"Total Parquet size: {total_bytes:,} bytes")

        print(
            "\nDelta transaction and physical data-file checks passed."
        )
        print(
            "Note: this verification does not perform a Spark "
            "read-back of the written Delta dataset."
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
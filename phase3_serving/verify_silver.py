from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Configure Spark with Delta Lake dependencies
builder = (
    SparkSession.builder
    .appName("CW2_Phase3_Silver_Verification")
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

# Add the compatible Delta Lake package to Spark
spark = configure_spark_with_delta_pip(builder).getOrCreate()

silver_path = "data/processed/silver_delta"
rejects_path = "data/processed/silver_delta_rejects"

try:
    df = spark.read.format("delta").load(silver_path)
    rejects = spark.read.format("delta").load(rejects_path)

    print("\n===== SILVER SCHEMA =====")
    df.printSchema()

    print("\n===== SILVER RECORD COUNT =====")
    print(df.count())

    print("\n===== REJECTED RECORD COUNT =====")
    print(rejects.count())

    print("\n===== WAREHOUSE CATEGORY COUNTS =====")
    df.groupBy("category").count().orderBy("category").show()

    print("\n===== PRODUCT ID VALIDATION =====")
    print("Distinct products:", df.select("product_id").distinct().count())
    print("Null product IDs:", df.filter("product_id IS NULL").count())

    print("\n===== DASHBOARD METRIC SUMMARY =====")
    df.select("primary_metric", "secondary_metric").summary().show()

    print("\n===== SAMPLE SILVER RECORDS =====")
    df.select(
        "record_id",
        "product_id",
        "category",
        "primary_metric",
        "secondary_metric",
        "target_label",
        "summary_context"
    ).show(5, truncate=False)

finally:
    spark.stop()

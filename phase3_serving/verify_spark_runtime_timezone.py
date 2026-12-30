from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CW2_Timezone_Diagnostic")
    .master("local[*]")
    .getOrCreate()
)

print("\nSPARK RUNTIME TIMEZONE DIAGNOSTIC")
print("=" * 60)

print("Spark version:", spark.version)

print(
    "Spark SQL session timezone:",
    spark.conf.get("spark.sql.session.timeZone")
)

print(
    "JVM default timezone:",
    spark._jvm.java.util.TimeZone.getDefault().getID()
)

print(
    "JVM timezone display name:",
    spark._jvm.java.util.TimeZone.getDefault().getDisplayName()
)

print("\nTIMESTAMP PARSING TEST")
print("=" * 60)

spark.sql("""
    SELECT
        '2024-01-01 00:00:00' AS original_text,
        to_timestamp('2024-01-01 00:00:00') AS parsed_timestamp,
        unix_timestamp(
            to_timestamp('2024-01-01 00:00:00')
        ) AS parsed_epoch
""").show(truncate=False)

spark.stop()
print("\nDiagnostic completed. Spark session stopped.")

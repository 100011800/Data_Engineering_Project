from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lower, trim, regexp_extract,
    when, length, count, sum as spark_sum,
    to_timestamp, to_date, year, month, coalesce,
    lit, current_timestamp
)
from pyspark.sql.types import StringType

# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT = "Global Product Recall and Consumer Safety Monitoring System"

HDFS_RAW = "hdfs://master-node:9000/global-recall/raw"
HDFS_PROCESSED = "hdfs://master-node:9000/global-recall/processed"

RECALL_FILE = HDFS_RAW + "/recalls_20261213_025820.csv"
MEDIA_FILE = HDFS_RAW + "/media_20261213_025820.csv"

# --------------------------------------------------
# 2. START SPARK SESSION
# --------------------------------------------------


spark = (
    SparkSession.builder
    .appName("GlobalProductRecallProcessing")
    .config("spark.driver.host", "100.120.77.1")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.driver.port", "43083")
    .config("spark.driver.blockManager.port", "43084")
    .config("spark.driver.blockManager.bindAddress", "0.0.0.0")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print(PROJECT)
print("=" * 60)

print("Spark version:", spark.version)
print("Application ID:", spark.sparkContext.applicationId)
print("Master:", spark.sparkContext.master)

# --------------------------------------------------
# 3. READ RAW DATA FROM HDFS
# --------------------------------------------------

print("\nReading recall records from HDFS...")

recalls = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("multiLine", True)
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    .csv(RECALL_FILE)
)

print("Reading media metadata from HDFS...")

media = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("multiLine", True)
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    .csv(MEDIA_FILE)
)

# --------------------------------------------------
# 4. VALIDATE INPUT DATA
# --------------------------------------------------

print("\nRecall columns:")
recalls.printSchema()

print("\nMedia columns:")
media.printSchema()

recall_count = recalls.count()
media_count = media.count()

print("\nINPUT DATA SUMMARY")
print("------------------")
print("Recall records:", recall_count)
print("Media records:", media_count)

print("\nRecords by source:")
recalls.groupBy("source").count().show(truncate=False)

print("\nSample recall records:")
recalls.select(
    "record_id", "source", "title"
).show(5, truncate=False)

# Stop if required input data is missing.
if recall_count == 0:
    raise Exception("No recall records found in HDFS!")

if media_count == 0:
    raise Exception("No media records found in HDFS!")

print("\nHDFS input validation completed.")

# --------------------------------------------------
# 5. CLEAN AND STANDARDISE RECALL DATA
# --------------------------------------------------

print("\nCleaning recall records...")

recalls = recalls.dropDuplicates(["record_id"])

recalls = recalls.fillna({
    "source": "Unknown",
    "title": "",
    "notice_text": "",
    "source_url": ""
})

text_col = col("notice_text")

# Extract product names using source-specific patterns.
product_name = when(
    col("source") == "US CPSC",
    regexp_extract(text_col, r"Name of Product:\s*(.*?)\s+Hazard:", 1)
).when(
    col("source") == "EU Safety Gate",
    regexp_extract(text_col, r"Product\s+(.*?)\s+Brand", 1)
).when(
    col("source") == "UK OPSS",
    regexp_extract(text_col, r"Product:\s*(.*?)\s+Hazard:", 1)
).when(
    col("source") == "Health Canada",
    regexp_extract(text_col, r"Summary\s+Product\s+(.*?)\s+Issue", 1)
)

# Extract hazard descriptions.
hazard = when(
    col("source") == "US CPSC",
    regexp_extract(text_col, r"Hazard:\s*(.*?)\s+Remedy:", 1)
).when(
    col("source") == "EU Safety Gate",
    regexp_extract(text_col, r"Risks\s+(.*?)\s+Download", 1)
).when(
    col("source") == "UK OPSS",
    regexp_extract(text_col, r"Hazard:\s*(.*?)\s+Corrective action:", 1)
).when(
    col("source") == "Health Canada",
    regexp_extract(text_col, r"Issue\s+(.*?)\s+What to do", 1)
)

# Extract corrective actions.
action = when(
    col("source") == "US CPSC",
    regexp_extract(text_col, r"Remedy:\s*(.*?)\s+Recall Date:", 1)
).when(
    col("source") == "UK OPSS",
    regexp_extract(text_col, r"Corrective action:\s*(.*)", 1)
).when(
    col("source") == "Health Canada",
    regexp_extract(text_col, r"What to do\s+(.*)", 1)
)

recalls = (
    recalls
    .withColumn(
        "recall_date",
        when(
            col("source") == "UK OPSS",
            to_date(
                regexp_extract(
                    text_col,
                    r"Recall/alert date:\s*(\d{1,2} [A-Za-z]+ \d{4})",
                    1
                ),
                "d MMMM yyyy"
            )
        )
    )
    .withColumn("product_name", trim(coalesce(product_name, lit(""))))
    .withColumn("hazard_description", trim(coalesce(hazard, lit(""))))
    .withColumn("corrective_action", trim(coalesce(action, lit(""))))
)

# Extract brand names where the source provides a clear pattern.
brand = when(
    col("source") == "EU Safety Gate",
    regexp_extract(text_col, r"Brand\s+(.*?)\s+Risks", 1)
).when(
    col("source") == "Health Canada",
    regexp_extract(text_col, r"Brand\(s\)\s*(.*?)\s+(?:Summary|Product|Issue)", 1)
)

recalls = recalls.withColumn(
    "brand_name", trim(coalesce(brand, lit("")))
)

# Extract product category and risk level from UK notices.
recalls = (
    recalls
    .withColumn(
        "product_category",
        when(
            col("source") == "UK OPSS",
            regexp_extract(
                text_col,
                r"Product category:\s*(.*?)\s+Measure type:",
                1
            )
        ).otherwise(lit(""))
    )
    .withColumn(
        "risk_level",
        when(
            col("source") == "UK OPSS",
            regexp_extract(text_col, r"Risk level:\s*(.*?)\s+Product category:", 1)
        ).otherwise(lit(""))
    )
)

# Standardise empty strings and whitespace.
for field in [
    "product_name",
    "brand_name",
    "product_category",
    "hazard_description",
    "corrective_action",
    "risk_level"
]:
    recalls = recalls.withColumn(
        field,
        trim(coalesce(col(field), lit("")))
    )

print("Recall cleaning and extraction completed.")

# --------------------------------------------------
# 6. LINK RECALLS WITH MEDIA METADATA
# --------------------------------------------------

print("\nLinking media records...")

media = media.dropDuplicates(["media_id"])

media_summary = (
    media.groupBy("record_id")
    .agg(count("*").alias("actual_media_count"))
)

recalls = recalls.join(
    media_summary,
    on="record_id",
    how="left"
)

recalls = recalls.fillna({"actual_media_count": 0})

recalls = recalls.withColumn(
    "has_media",
    when(col("actual_media_count") > 0, 1).otherwise(0)
)

# --------------------------------------------------
# 7. DATA QUALITY AND COMPLETENESS SCORE
# --------------------------------------------------

print("Calculating data completeness...")

recalls = recalls.withColumn(
    "has_product",
    when(length(col("product_name")) > 0, 1).otherwise(0)
).withColumn(
    "has_brand",
    when(length(col("brand_name")) > 0, 1).otherwise(0)
).withColumn(
    "has_hazard",
    when(length(col("hazard_description")) > 0, 1).otherwise(0)
).withColumn(
    "has_corrective_action",
    when(length(col("corrective_action")) > 0, 1).otherwise(0)
).withColumn(
    "has_category",
    when(length(col("product_category")) > 0, 1).otherwise(0)
)

# Five measurable fields, each worth 20 points.
recalls = recalls.withColumn(
    "completeness_score",
    (
        col("has_product")
        + col("has_brand")
        + col("has_hazard")
        + col("has_corrective_action")
        + col("has_category")
    ) * 20
)

print("\nDATA QUALITY SUMMARY")
print("--------------------")

recalls.select(
    spark_sum("has_product").alias("with_product"),
    spark_sum("has_brand").alias("with_brand"),
    spark_sum("has_hazard").alias("with_hazard"),
    spark_sum("has_corrective_action").alias("with_corrective_action"),
    spark_sum("has_category").alias("with_category"),
    spark_sum("has_media").alias("with_media")
).show()

recalls.select(
    "record_id",
    "source",
    "product_name",
    "brand_name",
    "hazard_description",
    "completeness_score"
).show(10, truncate=50)

# --------------------------------------------------
# 8. PREPARE PROCESSED DATASETS
# --------------------------------------------------

print("\nPreparing processed datasets...")

# Clean recall dataset
recalls_clean = recalls

# Clean media metadata
media_clean = media.select(
    "media_id",
    "record_id",
    "source",
    "media_url",
    "local_path",
    "media_type",
    "file_size_bytes"
)

# Recall count by source
source_summary = (
    recalls_clean
    .groupBy("source")
    .agg(count("*").alias("total_recalls"))
)

# Average completeness by source
quality_summary = (
    recalls_clean
    .groupBy("source")
    .agg(
        count("*").alias("total_records"),
        spark_sum("has_product").alias("records_with_product"),
        spark_sum("has_hazard").alias("records_with_hazard"),
        spark_sum("has_media").alias("records_with_media"),
        spark_sum("completeness_score").alias("total_completeness_score")
    )
    .withColumn(
        "average_completeness_score",
        col("total_completeness_score") / col("total_records")
    )
)

# --------------------------------------------------
# 9. SAVE RESULTS TO HDFS
# --------------------------------------------------

print("\nSaving cleaned recalls to HDFS...")

(
    recalls_clean.write
    .mode("overwrite")
    .option("header", True)
    .csv(HDFS_PROCESSED + "/recalls_clean")
)

print("Saving media metadata to HDFS...")

(
    media_clean.write
    .mode("overwrite")
    .option("header", True)
    .csv(HDFS_PROCESSED + "/media_clean")
)

print("Saving source summary to HDFS...")

(
    source_summary.write
    .mode("overwrite")
    .option("header", True)
    .csv(HDFS_PROCESSED + "/source_summary")
)

print("Saving quality summary to HDFS...")

(
    quality_summary.write
    .mode("overwrite")
    .option("header", True)
    .csv(HDFS_PROCESSED + "/quality_summary")
)

print("\nAll processed datasets saved successfully.")
# --------------------------------------------------
# 10. FINAL PROCESSING REPORT
# --------------------------------------------------

print("\n" + "=" * 60)
print("GLOBAL PRODUCT RECALL - PROCESSING REPORT")
print("=" * 60)

print("Spark application:", spark.sparkContext.applicationId)
print("Spark master:", spark.sparkContext.master)
print("Original recall records:", recall_count)
print("Unique recall records:", recalls_clean.count())
print("Media metadata records:", media_clean.count())

print("\nRecall summary:")
source_summary.show(truncate=False)

print("\nData quality summary:")
quality_summary.show(truncate=False)

print("\nHDFS output location:")
print(HDFS_PROCESSED)

print("\nPROCESSING COMPLETED SUCCESSFULLY")

spark.stop()

from pyspark import pipelines as dp
from pyspark.sql import functions as F

schema_location_base = spark.conf.get("schema_location_base")
raw_volume_base = spark.conf.get("raw_volume_base")


@dp.table(
    name="bronze_cm",
    comment="Raw Concomitant Medications CSV — append-only Auto Loader ingestion",
    cluster_by=["USUBJID"],
)
def bronze_cm():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{schema_location_base}/bronze_cm")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(f"{raw_volume_base}/cm")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

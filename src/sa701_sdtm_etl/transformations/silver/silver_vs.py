from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


@dp.temporary_view()
def vs_cleansed():
    return (
        spark.readStream.table("bronze_vs")
        .filter(F.col("USUBJID").isNotNull())
        .select(
            F.col("STUDYID"),
            F.col("USUBJID"),
            F.col("VSSEQ").cast(DoubleType()),
            F.upper(F.trim(F.col("VSTESTCD"))).alias("VSTESTCD"),
            F.col("VSORRES").cast(DoubleType()),
            F.col("VSORRESU"),
            F.col("VSSTRESN").cast(DoubleType()),
            F.col("VISITNUM").cast(DoubleType()),
            F.col("_ingested_at"),
        )
    )


dp.create_streaming_table(
    "silver_vs",
    comment="SDTM VS — vital signs, SCD Type 1",
    cluster_by=["USUBJID", "VSTESTCD"],
)

dp.create_auto_cdc_flow(
    target="silver_vs",
    source="vs_cleansed",
    keys=["USUBJID", "VSSEQ"],
    sequence_by="_ingested_at",
    stored_as_scd_type="1",
)

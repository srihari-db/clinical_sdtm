from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


@dp.temporary_view()
def dm_cleansed():
    return (
        spark.readStream.table("bronze_dm")
        .filter(F.col("USUBJID").isNotNull())
        .select(
            F.col("STUDYID"),
            F.col("USUBJID"),
            F.col("SUBJID"),
            F.col("AGE").cast(DoubleType()),
            F.upper(F.trim(F.col("SEX"))).alias("SEX"),
            F.upper(F.trim(F.col("RACE"))).alias("RACE"),
            F.upper(F.trim(F.col("ETHNIC"))).alias("ETHNIC"),
            F.upper(F.trim(F.col("COUNTRY"))).alias("COUNTRY"),
            F.col("ARM"),
            F.col("RFSTDTC").cast("string"),
            F.col("_ingested_at"),
        )
    )


dp.create_streaming_table(
    "silver_dm",
    comment="SDTM DM — cleansed demographics, SCD Type 1 upsert on USUBJID",
    cluster_by=["USUBJID"],
)

dp.create_auto_cdc_flow(
    target="silver_dm",
    source="dm_cleansed",
    keys=["USUBJID"],
    sequence_by="_ingested_at",
    stored_as_scd_type="1",
)

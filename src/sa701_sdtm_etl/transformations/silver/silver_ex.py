from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


@dp.temporary_view()
def ex_cleansed():
    return (
        spark.readStream.table("bronze_ex")
        .filter(F.col("USUBJID").isNotNull())
        .select(
            F.col("STUDYID"),
            F.col("USUBJID"),
            F.col("EXSEQ").cast(DoubleType()),
            F.col("EXTRT"),
            F.col("EXDOSE").cast(DoubleType()),
            F.col("EXDOSFRM"),
            F.col("EXROUTE"),
            F.col("EXSTDTC").cast("string"),
            F.col("VISITNUM").cast(DoubleType()),
            F.col("_ingested_at"),
        )
    )


dp.create_streaming_table(
    "silver_ex",
    comment="SDTM EX — study treatment exposure, SCD Type 1",
    cluster_by=["USUBJID"],
)

dp.create_auto_cdc_flow(
    target="silver_ex",
    source="ex_cleansed",
    keys=["USUBJID", "EXSEQ"],
    sequence_by="_ingested_at",
    stored_as_scd_type="1",
)

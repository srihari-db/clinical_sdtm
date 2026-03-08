from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_dm",
    comment="SDTM DM domain — final subject demographics, DOMAIN column added",
    cluster_by=["USUBJID"],
)
def sdtm_dm():
    return spark.read.table("silver_dm").select(
        F.lit("DM").alias("DOMAIN"),
        "STUDYID", "USUBJID", "SUBJID",
        "AGE", "SEX", "RACE", "ETHNIC", "COUNTRY",
        "ARM", "RFSTDTC",
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_cm",
    comment="SDTM CM domain — concomitant medications with AI-mapped INN names",
    cluster_by=["USUBJID"],
)
def sdtm_cm():
    return spark.read.table("silver_cm").select(
        F.lit("CM").alias("DOMAIN"),
        "STUDYID", "USUBJID", "CMSEQ",
        "CMTRT", "CMDECOD", "CMINDC",
        "CMDOSE", "CMROUTE", "CMSTDTC",
    )

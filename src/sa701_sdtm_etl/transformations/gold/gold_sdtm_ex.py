from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_ex",
    comment="SDTM EX domain — study treatment exposure",
    cluster_by=["USUBJID"],
)
def sdtm_ex():
    return spark.read.table("silver_ex").select(
        F.lit("EX").alias("DOMAIN"),
        "STUDYID", "USUBJID", "EXSEQ",
        "EXTRT", "EXDOSE", "EXDOSFRM", "EXROUTE", "EXSTDTC", "VISITNUM",
    )

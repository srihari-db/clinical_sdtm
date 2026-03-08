from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_lb",
    comment="SDTM LB domain — lab results with AI-classified LBNRIND",
    cluster_by=["USUBJID", "LBTESTCD"],
)
def sdtm_lb():
    return spark.read.table("silver_lb").select(
        F.lit("LB").alias("DOMAIN"),
        "STUDYID", "USUBJID", "LBSEQ",
        "LBTESTCD", "LBORRES", "LBORRESU",
        "LBNRLO", "LBNRHI", "LBNRIND", "VISITNUM",
    )

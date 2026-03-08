from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_vs",
    comment="SDTM VS domain — vital signs",
    cluster_by=["USUBJID", "VSTESTCD"],
)
def sdtm_vs():
    return spark.read.table("silver_vs").select(
        F.lit("VS").alias("DOMAIN"),
        "STUDYID", "USUBJID", "VSSEQ",
        "VSTESTCD", "VSORRES", "VSORRESU", "VSSTRESN", "VISITNUM",
    )

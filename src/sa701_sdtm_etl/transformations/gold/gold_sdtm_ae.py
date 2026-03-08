from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_ae",
    comment="SDTM AE domain — adverse events with AI-normalized MedDRA terms",
    cluster_by=["USUBJID"],
)
def sdtm_ae():
    return spark.read.table("silver_ae").select(
        F.lit("AE").alias("DOMAIN"),
        "STUDYID", "USUBJID", "AESEQ",
        "AETERM", "AEDECOD", "AEBODSYS",
        "AESEV", "AESER", "AEREL", "AESTDTC",
    )

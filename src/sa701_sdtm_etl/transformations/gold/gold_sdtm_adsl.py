from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="sdtm_adsl",
    comment="Subject-level analysis dataset — DM + AE count + total dose (cross-domain gold view)",
    cluster_by=["USUBJID"],
)
def sdtm_adsl():
    dm = spark.read.table("silver_dm")

    ae_counts = (
        spark.read.table("silver_ae")
        .groupBy("USUBJID")
        .agg(F.count("AESEQ").alias("AE_COUNT"))
    )

    ex_dose = (
        spark.read.table("silver_ex")
        .groupBy("USUBJID")
        .agg(F.sum("EXDOSE").alias("TOTAL_DOSE"))
    )

    return (
        dm.join(ae_counts, on="USUBJID", how="left")
          .join(ex_dose, on="USUBJID", how="left")
          .select(
              "STUDYID", "USUBJID", "SUBJID",
              "AGE", "SEX", "RACE", "ETHNIC", "COUNTRY",
              "ARM", "RFSTDTC",
              F.coalesce("AE_COUNT", F.lit(0)).alias("AE_COUNT"),
              F.coalesce("TOTAL_DOSE", F.lit(0.0)).alias("TOTAL_DOSE"),
          )
    )

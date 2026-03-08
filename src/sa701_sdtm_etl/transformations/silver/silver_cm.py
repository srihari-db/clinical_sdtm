from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

AI_MODEL = "databricks-meta-llama-3-3-70b-instruct"


@dp.temporary_view()
def cm_cleansed():
    return (
        spark.readStream.table("bronze_cm")
        .filter(F.col("USUBJID").isNotNull())
        # ai_query: map trade name → INN (International Nonproprietary Name)
        .withColumn(
            "CMDECOD",
            F.expr(
                f"""ai_query(
                    '{AI_MODEL}',
                    concat(
                        'Convert this drug trade name to its INN (International Nonproprietary Name) generic name. '
                        'Return only the generic name in uppercase, no explanation: ',
                        CMTRT
                    )
                )"""
            ),
        )
        .select(
            F.col("STUDYID"),
            F.col("USUBJID"),
            F.col("CMSEQ").cast(DoubleType()),
            F.col("CMTRT"),
            F.col("CMDECOD"),
            F.col("CMINDC"),
            F.col("CMDOSE").cast(DoubleType()),
            F.col("CMROUTE"),
            F.col("CMSTDTC").cast("string"),
            F.col("_ingested_at"),
        )
    )


dp.create_streaming_table(
    "silver_cm",
    comment="SDTM CM — concomitant medications with AI-mapped INN drug names (CMDECOD), SCD Type 1",
    cluster_by=["USUBJID"],
)

dp.create_auto_cdc_flow(
    target="silver_cm",
    source="cm_cleansed",
    keys=["USUBJID", "CMSEQ"],
    sequence_by="_ingested_at",
    stored_as_scd_type="1",
)

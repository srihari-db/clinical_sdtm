from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

AI_MODEL = "databricks-meta-llama-3-3-70b-instruct"


@dp.temporary_view()
def ae_cleansed():
    return (
        spark.readStream.table("bronze_ae")
        .filter(F.col("USUBJID").isNotNull())
        # ai_query: normalize free-text AE term → MedDRA-like preferred term
        .withColumn(
            "AEDECOD",
            F.expr(
                f"""ai_query(
                    '{AI_MODEL}',
                    concat(
                        'Normalize this adverse event term to a standard MedDRA preferred term. '
                        'Return only the normalized term, no explanation: ',
                        AETERM
                    )
                )"""
            ),
        )
        # ai_query: standardize body system text → MedDRA System Organ Class
        .withColumn(
            "AEBODSYS",
            F.expr(
                f"""ai_query(
                    '{AI_MODEL}',
                    concat(
                        'Map this body system description to the correct MedDRA System Organ Class (SOC). '
                        'Return only the SOC name in uppercase, no explanation: ',
                        AEBODSYS_RAW
                    )
                )"""
            ),
        )
        .select(
            F.col("STUDYID"),
            F.col("USUBJID"),
            F.col("AESEQ").cast(DoubleType()),
            F.col("AETERM"),
            F.col("AEDECOD"),
            F.col("AEBODSYS"),
            F.upper(F.trim(F.col("AESEV"))).alias("AESEV"),
            F.upper(F.trim(F.col("AESER"))).alias("AESER"),
            F.upper(F.trim(F.col("AEREL"))).alias("AEREL"),
            F.col("AESTDTC").cast("string"),
            F.col("_ingested_at"),
        )
    )


dp.create_streaming_table(
    "silver_ae",
    comment="SDTM AE — AI-normalized event terms (AEDECOD) and body systems (AEBODSYS), SCD Type 1",
    cluster_by=["USUBJID"],
)

dp.create_auto_cdc_flow(
    target="silver_ae",
    source="ae_cleansed",
    keys=["USUBJID", "AESEQ"],
    sequence_by="_ingested_at",
    stored_as_scd_type="1",
)

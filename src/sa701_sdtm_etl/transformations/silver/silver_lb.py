from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

AI_MODEL = "databricks-meta-llama-3-3-70b-instruct"


@dp.temporary_view()
def lb_cleansed():
    return (
        spark.readStream.table("bronze_lb")
        .filter(F.col("USUBJID").isNotNull())
        # ai_query: determine normal range interpretation LOW/NORMAL/HIGH
        .withColumn(
            "LBNRIND",
            F.expr(
                f"""ai_query(
                    '{AI_MODEL}',
                    concat(
                        'A lab result is ', LBORRES,
                        ' with normal range ', LBNRLO, ' to ', LBNRHI,
                        '. Classify as exactly one word: LOW, NORMAL, or HIGH. Return only that word.'
                    )
                )"""
            ),
        )
        .select(
            F.col("STUDYID"),
            F.col("USUBJID"),
            F.col("LBSEQ").cast(DoubleType()),
            F.upper(F.trim(F.col("LBTESTCD"))).alias("LBTESTCD"),
            F.col("LBORRES").cast(DoubleType()),
            F.col("LBORRESU"),
            F.col("LBNRLO").cast(DoubleType()),
            F.col("LBNRHI").cast(DoubleType()),
            F.upper(F.trim(F.col("LBNRIND"))).alias("LBNRIND"),
            F.col("VISITNUM").cast(DoubleType()),
            F.col("_ingested_at"),
        )
    )


dp.create_streaming_table(
    "silver_lb",
    comment="SDTM LB — lab results with AI-classified normal range indicator (LBNRIND), SCD Type 1",
    cluster_by=["USUBJID", "LBTESTCD"],
)

dp.create_auto_cdc_flow(
    target="silver_lb",
    source="lb_cleansed",
    keys=["USUBJID", "LBSEQ"],
    sequence_by="_ingested_at",
    stored_as_scd_type="1",
)

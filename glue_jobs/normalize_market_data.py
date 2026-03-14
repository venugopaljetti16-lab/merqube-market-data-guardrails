"""
AWS Glue ETL Job: Market Data Normalization
Standardizes financial instrument identifiers (ISIN, SEDOL, CUSIP) across data sources
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def normalize_isin(isin_raw):
    """Normalize ISIN identifier to standard format"""
    if not isin_raw:
        return None
    cleaned = isin_raw.strip().upper()
    if len(cleaned) == 12 and cleaned[:2].isalpha():
        return cleaned
    return None


def normalize_sedol(sedol_raw):
    """Normalize SEDOL identifier to standard 7-character format"""
    if not sedol_raw:
        return None
    cleaned = sedol_raw.strip().upper().replace(" ", "")
    if len(cleaned) == 7:
        return cleaned
    return None


def normalize_cusip(cusip_raw):
    """Normalize CUSIP identifier to standard 9-character format"""
    if not cusip_raw:
        return None
    cleaned = cusip_raw.strip().upper().replace(" ", "")
    if len(cleaned) == 9:
        return cleaned
    return None


# Register UDFs
normalize_isin_udf = F.udf(normalize_isin, StringType())
normalize_sedol_udf = F.udf(normalize_sedol, StringType())
normalize_cusip_udf = F.udf(normalize_cusip, StringType())


def main():
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 'source_path', 'target_path'])

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    # Read raw market data from S3
    raw_df = spark.read.parquet(args['source_path'])

    # Apply normalization transformations
    normalized_df = raw_df \
        .withColumn("isin_normalized", normalize_isin_udf(F.col("isin_raw"))) \
        .withColumn("sedol_normalized", normalize_sedol_udf(F.col("sedol_raw"))) \
        .withColumn("cusip_normalized", normalize_cusip_udf(F.col("cusip_raw"))) \
        .withColumn("processing_timestamp", F.current_timestamp()) \
        .withColumn("data_quality_flag",
            F.when(
                (F.col("isin_normalized").isNotNull()) |
                (F.col("sedol_normalized").isNotNull()) |
                (F.col("cusip_normalized").isNotNull()),
                "VALID"
            ).otherwise("INVALID")
        )

    # Write normalized data to target S3 path (partitioned by date)
    normalized_df \
        .repartition(10) \
        .write \
        .mode("overwrite") \
        .partitionBy("data_date") \
        .parquet(args['target_path'])

    job.commit()


if __name__ == "__main__":
    main()

"""
AWS Glue ETL Job: Dimensional Model Builder
Builds fact/dimension tables with SCD Type 2 historical versioning
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime


def build_instrument_dimension(spark, normalized_df):
    """Build instrument dimension table with SCD Type 2"""

    # Get latest version of each instrument
    window_spec = Window.partitionBy("isin_normalized").orderBy(F.desc("processing_timestamp"))

    dim_instrument = normalized_df \
        .filter(F.col("isin_normalized").isNotNull()) \
        .select(
            F.col("isin_normalized").alias("instrument_id"),
            F.col("sedol_normalized").alias("sedol"),
            F.col("cusip_normalized").alias("cusip"),
            F.col("instrument_name"),
            F.col("instrument_type"),
            F.col("processing_timestamp").alias("effective_from"),
            F.lit(None).cast("timestamp").alias("effective_to"),
            F.lit(True).alias("is_current")
        ) \
        .withColumn("rn", F.row_number().over(window_spec)) \
        .filter(F.col("rn") == 1) \
        .drop("rn") \
        .withColumn("dim_instrument_key", F.monotonically_increasing_id())

    return dim_instrument


def build_market_data_fact(spark, normalized_df, dim_instrument):
    """Build market data fact table"""

    fact_market_data = normalized_df \
        .join(dim_instrument, normalized_df.isin_normalized == dim_instrument.instrument_id, "inner") \
        .select(
            F.col("dim_instrument_key"),
            F.col("data_date").alias("date_key"),
            F.col("source_id").alias("data_source_key"),
            F.col("price_open"),
            F.col("price_close"),
            F.col("price_high"),
            F.col("price_low"),
            F.col("volume"),
            F.col("processing_timestamp").alias("fact_created_at")
        )

    return fact_market_data


def main():
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 'normalized_path', 'dimension_path', 'fact_path'])

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    # Read normalized data
    normalized_df = spark.read.parquet(args['normalized_path'])

    # Build dimension tables
    dim_instrument = build_instrument_dimension(spark, normalized_df)

    # Build fact tables
    fact_market_data = build_market_data_fact(spark, normalized_df, dim_instrument)

    # Write dimension tables
    dim_instrument.write.mode("overwrite").parquet(f"{args['dimension_path']}/dim_instrument")

    # Write fact tables (partitioned by date)
    fact_market_data \
        .write \
        .mode("overwrite") \
        .partitionBy("date_key") \
        .parquet(f"{args['fact_path']}/fact_market_data")

    job.commit()


if __name__ == "__main__":
    main()

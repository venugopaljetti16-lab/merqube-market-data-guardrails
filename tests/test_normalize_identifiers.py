"""
Unit tests for financial identifier normalization logic
"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
import sys
sys.path.insert(0, '../glue_jobs')


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("test_normalize_identifiers") \
        .master("local[2]") \
        .getOrCreate()


def test_normalize_isin_valid(spark):
    """Test ISIN normalization with valid input"""
    from normalize_market_data import normalize_isin_udf

    schema = StructType([StructField("isin_raw", StringType(), True)])
    data = [("us0378331005",), ("  GB0002374006  ",), ("DE0005140008",)]
    df = spark.createDataFrame(data, schema)

    result = df.withColumn("isin_normalized", normalize_isin_udf(df.isin_raw)).collect()

    assert result[0].isin_normalized == "US0378331005"
    assert result[1].isin_normalized == "GB0002374006"
    assert result[2].isin_normalized == "DE0005140008"


def test_normalize_isin_invalid(spark):
    """Test ISIN normalization with invalid input"""
    from normalize_market_data import normalize_isin_udf

    schema = StructType([StructField("isin_raw", StringType(), True)])
    data = [("INVALID",), ("12345",), (None,)]
    df = spark.createDataFrame(data, schema)

    result = df.withColumn("isin_normalized", normalize_isin_udf(df.isin_raw)).collect()

    assert result[0].isin_normalized is None
    assert result[1].isin_normalized is None
    assert result[2].isin_normalized is None


def test_normalize_sedol_valid(spark):
    """Test SEDOL normalization with valid input"""
    from normalize_market_data import normalize_sedol_udf

    schema = StructType([StructField("sedol_raw", StringType(), True)])
    data = [("0263494",), ("  B1XZS82  ",), ("b1xzs82",)]
    df = spark.createDataFrame(data, schema)

    result = df.withColumn("sedol_normalized", normalize_sedol_udf(df.sedol_raw)).collect()

    assert result[0].sedol_normalized == "0263494"
    assert result[1].sedol_normalized == "B1XZS82"
    assert result[2].sedol_normalized == "B1XZS82"


def test_normalize_cusip_valid(spark):
    """Test CUSIP normalization with valid input"""
    from normalize_market_data import normalize_cusip_udf

    schema = StructType([StructField("cusip_raw", StringType(), True)])
    data = [("037833100",), ("  594918104  ",), ("594918104",)]
    df = spark.createDataFrame(data, schema)

    result = df.withColumn("cusip_normalized", normalize_cusip_udf(df.cusip_raw)).collect()

    assert result[0].cusip_normalized == "037833100"
    assert result[1].cusip_normalized == "594918104"
    assert result[2].cusip_normalized == "594918104"


def test_data_quality_flag(spark):
    """Test data quality flag logic"""
    from normalize_market_data import normalize_isin_udf, normalize_sedol_udf, normalize_cusip_udf
    from pyspark.sql import functions as F

    schema = StructType([
        StructField("isin_raw", StringType(), True),
        StructField("sedol_raw", StringType(), True),
        StructField("cusip_raw", StringType(), True),
    ])
    data = [
        ("US0378331005", "0263494", "037833100"),  # All valid
        ("INVALID", "INVALID", "INVALID"),          # All invalid
        ("US0378331005", None, None),               # ISIN only
    ]
    df = spark.createDataFrame(data, schema)

    result = df \
        .withColumn("isin_normalized", normalize_isin_udf(F.col("isin_raw"))) \
        .withColumn("sedol_normalized", normalize_sedol_udf(F.col("sedol_raw"))) \
        .withColumn("cusip_normalized", normalize_cusip_udf(F.col("cusip_raw"))) \
        .withColumn("data_quality_flag",
            F.when(
                (F.col("isin_normalized").isNotNull()) |
                (F.col("sedol_normalized").isNotNull()) |
                (F.col("cusip_normalized").isNotNull()),
                "VALID"
            ).otherwise("INVALID")
        ).collect()

    assert result[0].data_quality_flag == "VALID"
    assert result[1].data_quality_flag == "INVALID"
    assert result[2].data_quality_flag == "VALID"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])

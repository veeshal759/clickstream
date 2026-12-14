from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType
)

def create_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.streaming.schemaInference", "false")
        .getOrCreate()
    )

CLICKSTREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("page", StructType([
        StructField("url", StringType(), True),
        StructField("title", StringType(), True),
        StructField("referrer", StringType(), True),
    ]), True),
    StructField("client", StructType([
        StructField("user_agent", StringType(), True),
        StructField("ip", StringType(), True),
        StructField("device_id", StringType(), True),
    ]), True),
    StructField("commerce", StructType([
        StructField("product_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("currency", StringType(), True),
    ]), True),
    StructField("_corrupt_record", StringType(), True),
])

import argparse
from pyspark.sql import functions as F
from common import create_spark, CLICKSTREAM_SCHEMA

BOT_PATTERN = r"(?i)(bot|crawler|spider|slurp|headless|facebookexternalhit|preview)"

def classify_user_agent(df):
    ua = F.coalesce(F.col("client.user_agent"), F.lit(""))
    return (
        df.withColumn(
            "browser",
            F.when(ua.rlike(r"(?i)edg/"), "Edge")
             .when(ua.rlike(r"(?i)opr/"), "Opera")
             .when(ua.rlike(r"(?i)chrome/"), "Chrome")
             .when(ua.rlike(r"(?i)firefox/"), "Firefox")
             .when(ua.rlike(r"(?i)safari/") & ~ua.rlike(r"(?i)chrome/"), "Safari")
             .otherwise("Other")
        )
        .withColumn(
            "device_type",
            F.when(ua.rlike(r"(?i)ipad|tablet"), "Tablet")
             .when(ua.rlike(r"(?i)mobile|iphone|android"), "Mobile")
             .when(ua == "", "Unknown")
             .otherwise("Desktop")
        )
    )

def main():
    parser = argparse.ArgumentParser(description="Stream JSON clickstream files into cleaned Parquet bronze data.")
    parser.add_argument("--input", default="data/input")
    parser.add_argument("--output", default="output")
    parser.add_argument("--checkpoint", default=".checkpoints/clickstream_ingest")
    parser.add_argument("--max-files-per-trigger", type=int, default=10)
    args = parser.parse_args()

    spark = create_spark("ClickstreamStructuredStreamingIngestion")
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .schema(CLICKSTREAM_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("multiLine", "false")
        .option("maxFilesPerTrigger", args.max_files_per_trigger)
        .json(args.input)
    )

    parsed = (
        raw.withColumn(
            "event_time",
            F.coalesce(
                F.to_timestamp("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
                F.to_timestamp("event_timestamp", "yyyy-MM-dd'T'HH:mm:ssXXX"),
                F.to_timestamp("event_timestamp", "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp("event_timestamp")
            )
        )
        .withColumn("url", F.col("page.url"))
        .withColumn("user_agent", F.col("client.user_agent"))
        .withColumn("event_type", F.lower(F.trim("event_type")))
        .withColumn("event_date", F.to_date("event_time"))
    )

    def write_batch(batch_df, batch_id: int):
        # Deterministic batch paths + overwrite make retries of the same micro-batch idempotent.
        batch_root = args.output.rstrip("/")
        quarantine_path = f"{batch_root}/quarantine/batch_id={batch_id}"
        bronze_path = f"{batch_root}/bronze/batch_id={batch_id}"

        malformed = batch_df.filter(
            F.col("_corrupt_record").isNotNull() |
            F.col("event_time").isNull() |
            F.col("event_id").isNull() |
            F.col("user_id").isNull() |
            F.col("event_type").isNull()
        )
        if malformed.limit(1).count():
            (malformed.write.mode("overwrite").json(quarantine_path))

        valid = (
            batch_df.filter(
                F.col("_corrupt_record").isNull() &
                F.col("event_time").isNotNull() &
                F.col("event_id").isNotNull() &
                F.col("user_id").isNotNull() &
                F.col("event_type").isNotNull()
            )
            .filter(~F.coalesce(F.col("user_agent"), F.lit("")).rlike(BOT_PATTERN))
        )
        valid = classify_user_agent(valid).select(
            "event_id", "user_id", "event_type", "event_time", "event_date",
            "url", "browser", "device_type", "user_agent",
            F.col("client.ip").alias("ip"),
            F.col("client.device_id").alias("device_id"),
            F.col("commerce.product_id").alias("product_id"),
            F.col("commerce.order_id").alias("order_id"),
            F.col("commerce.value").alias("event_value"),
            F.col("commerce.currency").alias("currency"),
            "page", "client", "commerce"
        )

        if valid.limit(1).count():
            (valid.write.mode("overwrite")
             .partitionBy("event_date")
             .parquet(bronze_path))
        print(f"Completed micro-batch {batch_id}")

    query = (
        parsed.writeStream
        .foreachBatch(write_batch)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime="10 seconds")
        .start()
    )
    print("Streaming ingestion started. Add JSON files to the input directory.")
    print("Press Ctrl+C to stop; then run src/build_analytics.py.")
    query.awaitTermination()

if __name__ == "__main__":
    main()

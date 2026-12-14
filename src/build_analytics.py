import argparse
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import create_spark

def main():
    parser = argparse.ArgumentParser(description="Build session-level and daily clickstream analytics from bronze Parquet.")
    parser.add_argument("--input", default="output/bronze")
    parser.add_argument("--output", default="output")
    args = parser.parse_args()

    spark = create_spark("ClickstreamSessionAnalytics")
    spark.sparkContext.setLogLevel("WARN")

    events = spark.read.parquet(args.input)

    # Defensive de-duplication: event_id is the source-system event key.
    events = events.dropDuplicates(["event_id"]).filter(
        F.col("event_time").isNotNull() & F.col("user_id").isNotNull()
    )

    # Static session_window aggregation runs after ingestion has stopped or a chosen
    # ingestion snapshot is available. A gap of 30 minutes starts a new session.
    sessionized = (
        events.groupBy(
            "user_id",
            F.session_window("event_time", "30 minutes").alias("session_window")
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
            F.countDistinct("url").alias("unique_urls"),
            F.min("event_time").alias("session_start"),
            F.max("event_time").alias("session_end"),
            F.sum(F.when(F.col("event_type").isin("add_to_cart", "purchase"), 1).otherwise(0)).alias("conversion_events"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_cart_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_events"),
            F.sum(F.when(F.col("event_type") == "purchase", F.coalesce(F.col("event_value"), F.lit(0.0))).otherwise(0.0)).alias("purchase_revenue"),
            F.first("browser", ignorenulls=True).alias("browser"),
            F.first("device_type", ignorenulls=True).alias("device_type")
        )
        .withColumn("session_duration_seconds",
                    F.col("session_end").cast("long") - F.col("session_start").cast("long"))
        .withColumn("session_date", F.to_date("session_start"))
        .withColumn(
            "session_id",
            F.sha2(F.concat_ws("||", F.col("user_id"),
                               F.col("session_start").cast("string"),
                               F.col("session_end").cast("string")), 256)
        )
        .drop("session_window")
        .withColumn("has_conversion", F.col("conversion_events") > 0)
    )

    session_path = f"{args.output.rstrip('/')}/session_metrics"
    (sessionized.write.mode("overwrite")
     .partitionBy("session_date")
     .parquet(session_path))

    daily = (
        sessionized.groupBy("session_date")
        .agg(
            F.countDistinct("session_id").alias("daily_unique_sessions"),
            F.avg("session_duration_seconds").alias("avg_session_duration_seconds"),
            F.sum("page_views").alias("daily_page_views"),
            F.sum("conversion_events").alias("daily_conversion_events"),
            F.sum("purchase_events").alias("daily_purchases"),
            F.sum("purchase_revenue").alias("daily_purchase_revenue")
        )
        .orderBy("session_date")
    )

    daily_path = f"{args.output.rstrip('/')}/daily_summary"
    (daily.write.mode("overwrite")
     .partitionBy("session_date")
     .parquet(daily_path))

    # Human-readable report for quick inspection and submission evidence.
    report_path = f"{args.output.rstrip('/')}/daily_summary_csv"
    daily.coalesce(1).write.mode("overwrite").option("header", True).csv(report_path)

    print("\n=== DAILY CLICKSTREAM SUMMARY ===")
    daily.show(truncate=False)
    print(f"Session metrics: {session_path}")
    print(f"Daily summary:   {daily_path}")
    print(f"CSV report:      {report_path}")
    spark.stop()

if __name__ == "__main__":
    main()

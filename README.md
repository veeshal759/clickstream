# Spark Clickstream ETL Pipeline

A runnable PySpark project that ingests nested e-commerce clickstream JSON with Spark Structured Streaming, quarantines malformed records, filters bot traffic, enriches browser/device fields, and builds session-level and daily Parquet analytics.

## Architecture

```text
data/input/*.json
       |
       v
Spark Structured Streaming (file source, schema, permissive parsing)
       |                         |
       v                         v
output/bronze/              output/quarantine/
(cleaned Parquet)           (malformed/invalid JSON records)
       |
       v
build_analytics.py (batch snapshot)
       |
       +--> output/session_metrics/  (Parquet, partitioned by session_date)
       +--> output/daily_summary/    (Parquet, partitioned by session_date)
       +--> output/daily_summary_csv/ (CSV report folder)
```

**Why ingestion and session aggregation are separate:** Structured Streaming's file source is micro-batched. The project writes each micro-batch to a deterministic `batch_id` path, then runs exact `countDistinct(url)` session aggregation over the ingested snapshot. This avoids unsupported/expensive distinct state aggregation in a long-running streaming query and makes the session output reproducible. Run the aggregation after stopping ingestion, or against a completed input snapshot. For a continuously updating production service, schedule the aggregation incrementally with a durable state store/table format (for example Delta Lake or Apache Iceberg).

## Requirements

- Python 3.9–3.11 recommended
- Java 17 (Java 11 also commonly works with Spark 3.5)
- Apache Spark is supplied through PySpark; no separate Spark installation is required for local mode.
- Windows, Linux, or macOS

Check Java and Python:

```bash
java -version
python --version
```

## Setup

### Windows PowerShell

```powershell
cd spark_clickstream_etl
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### Linux / macOS

```bash
cd spark_clickstream_etl
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## Run it

The sample JSON file is already in `data/input/`.

**Terminal 1 — start streaming ingestion:**

Windows:
```powershell
python src/stream_ingest.py --input data/input --output output
```

Linux/macOS:
```bash
python src/stream_ingest.py --input data/input --output output
```

Wait until the sample file has been processed (look for `Completed micro-batch ...`), then press **Ctrl+C**.

**Terminal 2 — build session analytics:**

```bash
python src/build_analytics.py --input output/bronze --output output
```

Inspect:
- `output/session_metrics/` — session-level Parquet data
- `output/daily_summary/` — daily summary Parquet
- `output/daily_summary_csv/` — one or more CSV part files with headers
- `output/quarantine/` — malformed or invalid records, if any

To inspect Parquet output with PySpark:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Inspect").getOrCreate()
spark.read.parquet("output/session_metrics").show(truncate=False)
spark.read.parquet("output/daily_summary").show(truncate=False)
```

## Add more data

Drop additional newline-delimited JSON files into `data/input/` while ingestion is running. The file source detects new files. Do not modify a file after it has been consumed; write a new uniquely named file instead.

Example event:

```json
{
  "event_id": "evt-100",
  "user_id": "user-42",
  "event_type": "page_view",
  "event_timestamp": "2026-12-14T12:30:00Z",
  "page": {
    "url": "https://shop.example.com/products/42",
    "title": "Product 42",
    "referrer": "https://shop.example.com/"
  },
  "client": {
    "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0",
    "ip": "192.0.2.42",
    "device_id": "device-42"
  },
  "commerce": {
    "product_id": "42",
    "order_id": null,
    "value": null,
    "currency": "USD"
  }
}
```

## Session rules and metrics

- A new session begins when the gap between consecutive events for the same user is greater than 30 minutes.
- `page_views`: number of events whose `event_type` is `page_view`.
- `unique_urls`: exact distinct count of non-null URLs.
- `session_duration_seconds`: last event timestamp minus first event timestamp (not including the 30-minute timeout).
- `conversion_events`: `add_to_cart` plus `purchase` event count.
- Also reports add-to-cart count, purchase count, purchase revenue, browser and device type.

## Idempotency and scale notes

- Structured Streaming checkpointing tracks source progress.
- Each micro-batch writes to `bronze/batch_id=<id>` using overwrite, so retrying the same batch replaces that batch's output rather than appending duplicates.
- Session analytics are deterministic full-snapshot rebuilds and use overwrite, so rerunning the job does not duplicate output.
- `event_id` is used for defensive de-duplication.
- For terabyte-scale deployment: use a durable object store, tune shuffle partitions to cluster size, compact small files, enforce event-time retention, and store curated data in Delta/Iceberg/Hudi for transactional upserts and incremental recomputation. Do not use local disk for a production checkpoint.
- The simple user-agent classifier is intentionally dependency-free; replace it with a maintained UA parser for production-grade coverage.

## Troubleshooting

- **Java not found:** install a supported JDK and set `JAVA_HOME`, then reopen the terminal.
- **Python/Spark compatibility:** use Python 3.9–3.11 with the pinned PySpark 3.5.5 dependency.
- **No events processed:** ensure files are newline-delimited JSON (`.json`) and are placed in the input directory before or after starting the stream.
- **Re-run from scratch:** stop the stream and remove `output/` and `.checkpoints/`, then start again. Removing the checkpoint intentionally resets file-source progress.
- **Windows native Hadoop warning:** local Spark may print a winutils/Hadoop warning. If it is fatal in your environment, install Hadoop winutils matching your Hadoop build or run the project in WSL2.

## Expected sample behavior

The sample includes:
- One desktop Chrome user with page views, add-to-cart, and purchase events in one session.
- One mobile Safari user with two events separated by more than 30 minutes, producing two sessions.
- One Googlebot event, which is filtered out.

Exact output formatting and Spark-generated part filenames may vary by Spark version.

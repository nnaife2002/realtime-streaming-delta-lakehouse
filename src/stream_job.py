"""Spark Structured Streaming job: Kafka -> bronze / gold Delta tables.

Exactly-once design (all native Spark/Delta sinks — no Python code runs
inside the streaming queries, so nothing depends on the JVM calling back
into Python):
1. **Producer side** — the generator uses ``acks=all`` and idempotent
   production, and every reading carries a deterministic ``event_id``.
2. **Deduplication** — the bronze query applies a watermark and
   ``dropDuplicates(["event_id"])``, so producer retries never create a
   second row even if a micro-batch is replayed after a crash.
3. **Idempotent sinks** — bronze and quarantine are Delta streaming sinks
   in append mode; gold is a Delta streaming sink in complete mode, so
   each trigger rewrites gold from bronze and replays converge to the
   same table state instead of duplicating rows.
4. **Checkpointing** — each query has its own checkpoint directory under
   the configured checkpoint location (source offsets / processed files
   are tracked there), so a restart resumes exactly where the previous
   run stopped.

Late data
---------
A reading is late when it arrives more than the watermark (10 minutes)
after its ``event_time`` — i.e. ``ingestion_ts - event_time > watermark``,
which mirrors Spark's watermark rule (``max(event_time) - watermark``)
because on-time event times are ~ingestion time. On-time rows go to
bronze; late rows go to a quarantine Delta table (with ``late_by_minutes``)
for inspection instead of being silently dropped. Gold aggregates are
recomputed from bronze on every trigger, so late-but-within-watermark
data is still reflected correctly.

Usage::

    python -m src.stream_job [--config config/config.yaml]

Stop with Ctrl-C; the queries stop cleanly and the checkpoints are
preserved.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

from src.config import REPO_ROOT, load_config, resolve_path, validate_config  # noqa: E402
from src.transforms import (  # noqa: E402
    gold_aggregates,
    parse_readings,
    split_by_lateness,
)


def _parse_duration_to_minutes(value: str) -> int:
    """Parse a Spark-style duration like '10 minutes' to minutes."""
    parts = value.strip().split()
    if len(parts) != 2 or parts[1] not in ("minute", "minutes"):
        raise ValueError(f"Unsupported duration (expected '<n> minutes'): {value!r}")
    return int(parts[0])


def find_delta_jars() -> list[Path]:
    """Locate downloaded Delta jars, if any (see scripts/fetch_delta_jars.py)."""
    candidates = []
    env_dir = os.environ.get("DELTA_JARS_DIR")
    if env_dir:
        candidates.append(Path(env_dir))
    candidates.append(REPO_ROOT / ".delta-jars")
    candidates.append(Path.home() / ".cache" / "streaming-lakehouse" / "delta-jars")
    for directory in candidates:
        if not directory.is_dir():
            continue
        jars = sorted(directory.glob("delta-*.jar"))
        if jars and any("delta-spark" in jar.name for jar in jars):
            return jars
    return []


def build_spark(app_name: str = "realtime-streaming-delta-lakehouse",
                use_kafka: bool = False):
    """Build a local Spark session with Delta Lake support.

    Driver memory defaults to 1g (enough for the demo workload) and can be
    raised with the SPARK_DRIVER_MEMORY environment variable.

    The Kafka connector jar is only requested from Maven when ``use_kafka``
    is true; the file-source path needs no Kafka jar at all. Delta jars are
    taken from ``.delta-jars/`` when present (see
    ``scripts/fetch_delta_jars.py``) so the job also starts on machines
    where the JVM cannot reach Maven Central.
    """
    # Workers must use the same interpreter as this process (the venv
    # Python with PySpark installed). Without this, the JVM launches the
    # Python daemon with the system `python`, which has no PySpark and
    # dies immediately ("Broken pipe" from PythonWorkerFactory).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    spark_tmp = REPO_ROOT / ".spark-tmp"
    spark_tmp.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory",
                os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "4")
        # Keep spills on disk in the project tree, not in /tmp (often a
        # small tmpfs on shared machines).
        .config("spark.local.dir", str(spark_tmp))
    )
    if use_kafka:
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")

    jars = find_delta_jars()
    if jars:
        classpath = ":".join(str(jar) for jar in jars)
        builder = (
            builder.config("spark.driver.extraClassPath", classpath)
                   .config("spark.executor.extraClassPath", classpath)
        )
        return builder.getOrCreate()
    return configure_spark_with_delta_pip(builder).getOrCreate()


def ensure_tables(spark, cfg: dict) -> None:
    """Create bronze / gold / quarantine Delta tables if they do not exist."""
    bronze = resolve_path(cfg, "streaming", "bronze_table")
    gold = resolve_path(cfg, "streaming", "gold_table")
    quarantine = resolve_path(cfg, "streaming", "quarantine_table")
    for path in (bronze, gold, quarantine):
        path.mkdir(parents=True, exist_ok=True)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS delta.`{bronze}` (
            event_id STRING, device_id STRING, event_time TIMESTAMP,
            temperature_c DOUBLE, humidity_pct DOUBLE, ingestion_ts TIMESTAMP
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS delta.`{gold}` (
            window_start TIMESTAMP, window_end TIMESTAMP, device_id STRING,
            reading_count BIGINT, avg_temperature_c DOUBLE,
            avg_humidity_pct DOUBLE, min_temperature_c DOUBLE,
            max_temperature_c DOUBLE
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS delta.`{quarantine}` (
            event_id STRING, device_id STRING, event_time TIMESTAMP,
            temperature_c DOUBLE, humidity_pct DOUBLE, ingestion_ts TIMESTAMP,
            late_by_minutes DOUBLE
        ) USING DELTA
    """)


def start_queries(spark, cfg: dict, readings):
    """Start the three native streaming queries (bronze, quarantine, gold).

    Each query is a plain Spark/Delta streaming sink with its own
    checkpoint directory, so a restart resumes each one exactly where it
    stopped. No Python code runs inside the queries.
    """
    streaming_cfg = cfg["streaming"]
    watermark = streaming_cfg["watermark"]
    watermark_minutes = _parse_duration_to_minutes(watermark)
    window = streaming_cfg["window"]
    trigger = streaming_cfg["trigger"]
    checkpoint_root = resolve_path(cfg, "streaming", "checkpoint_location")
    bronze_path = str(resolve_path(cfg, "streaming", "bronze_table"))
    gold_path = str(resolve_path(cfg, "streaming", "gold_table"))
    quarantine_path = str(resolve_path(cfg, "streaming", "quarantine_table"))

    on_time, late = split_by_lateness(readings, watermark_minutes)

    # --- bronze: on-time rows, watermarked + deduplicated on event_id -----
    bronze_query = (
        on_time
        .withWatermark("event_time", watermark)
        .dropDuplicates(["event_id"])
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint_root / "bronze"))
        .option("path", bronze_path)
        .trigger(processingTime=trigger)
        .start()
    )

    # --- quarantine: late rows, kept for inspection ----------------------
    quarantine_query = (
        late
        .withColumn(
            "late_by_minutes",
            (F.unix_timestamp("ingestion_ts")
             - F.unix_timestamp("event_time")) / 60.0,
        )
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint_root / "quarantine"))
        .option("path", quarantine_path)
        .trigger(processingTime=trigger)
        .start()
    )

    # --- gold: windowed aggregates recomputed from bronze ----------------
    # Complete mode rewrites gold from bronze on every trigger, so a
    # replay converges to the same table instead of duplicating windows.
    bronze_stream = (
        spark.readStream.format("delta").load(bronze_path)
    )
    gold_query = (
        gold_aggregates(
            bronze_stream.withWatermark("event_time", watermark), window)
        .writeStream
        .format("delta")
        .outputMode("complete")
        .option("checkpointLocation", str(checkpoint_root / "gold"))
        .option("path", gold_path)
        .trigger(processingTime=trigger)
        .start()
    )
    return [bronze_query, quarantine_query, gold_query]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka -> Delta streaming job")
    parser.add_argument("--config", default=None, help="Path to config YAML")
    parser.add_argument("--source", choices=["kafka", "files"], default=None,
                        help="Streaming source (default: from config)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_config(args.config)
    validate_config(cfg)

    streaming_cfg = cfg["streaming"]
    source = args.source or streaming_cfg.get("source", "kafka")
    spark = build_spark(use_kafka=(source == "kafka"))
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark, cfg)

    if source == "kafka":
        kafka_cfg = cfg["kafka"]
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_cfg["bootstrap_servers"])
            .option("subscribe", kafka_cfg["topic"])
            .option("startingOffsets", kafka_cfg.get("starting_offsets", "latest"))
            .option("failOnDataLoss", "false")
            .load()
        )
        readings = parse_readings(raw)
    elif source == "files":
        from src.transforms import READING_SCHEMA, parse_json_stream

        input_dir = str(resolve_path(cfg, "streaming", "files_input_dir"))
        Path(input_dir).mkdir(parents=True, exist_ok=True)
        typed = (
            spark.readStream.format("json")
            .schema(READING_SCHEMA)
            .option("maxFilesPerTrigger", 10)
            .load(input_dir)
        )
        readings = parse_json_stream(typed)
    else:  # pragma: no cover - argparse choices guard this
        raise ValueError(f"Unknown source: {source}")

    queries = start_queries(spark, cfg, readings)
    for q in queries:
        print(f"Streaming query started (id={q.id}, name={q.name}).",
              flush=True)
    print("Checkpoints under: "
          f"{resolve_path(cfg, 'streaming', 'checkpoint_location')}. "
          "Press Ctrl-C to stop.", flush=True)
    try:
        for q in queries:
            q.awaitTermination()
    except KeyboardInterrupt:
        print("Stopping queries...", flush=True)
        for q in queries:
            q.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

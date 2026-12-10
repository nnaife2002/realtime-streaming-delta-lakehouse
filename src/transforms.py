"""Transformations for the streaming lakehouse.

The Spark-dependent functions here are deliberately small and pure over
DataFrames so they can be unit-tested with a local Spark session. The
exactly-once guarantees live in ``stream_job.py`` (idempotent Delta MERGEs);
these functions only shape the data.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

#: Schema of the JSON payload produced by ``src.generator``.
READING_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("device_id", StringType(), nullable=False),
    StructField("event_time", TimestampType(), nullable=False),
    StructField("temperature_c", DoubleType(), nullable=True),
    StructField("humidity_pct", DoubleType(), nullable=True),
    StructField("late", BooleanType(), nullable=True),
])

BRONZE_COLUMNS = ["event_id", "device_id", "event_time",
                  "temperature_c", "humidity_pct", "ingestion_ts"]


def parse_typed(df: DataFrame) -> DataFrame:
    """Validate and project an already-typed readings frame to bronze cols."""
    return (
        df.filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
        .select(*BRONZE_COLUMNS)
    )


def parse_readings(raw: DataFrame) -> DataFrame:
    """Parse the Kafka ``value`` column (JSON string) into typed columns.

    Malformed rows (unparseable JSON or a null ``event_id``) are dropped —
    they can never be deduplicated safely, so failing closed is correct.
    """
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), READING_SCHEMA).alias("r"),
        F.current_timestamp().alias("ingestion_ts"),
    )
    return parse_typed(parsed.select("r.*", "ingestion_ts"))


def parse_json_stream(df: DataFrame) -> DataFrame:
    """Project a JSON file-stream frame (already typed by its schema) to
    bronze columns. Used by the local file source; same contract as
    ``parse_readings``."""
    return parse_typed(df.withColumn("ingestion_ts", F.current_timestamp()))


def watermark_threshold(max_event_time: datetime, watermark_minutes: int) -> datetime:
    """Effective watermark for a micro-batch: events older than this are late.

    Spark's own watermark is ``max(event_time) - watermark``; this helper
    mirrors that rule so the batch split in ``foreachBatch`` matches it.
    """
    return max_event_time - timedelta(minutes=watermark_minutes)


def is_late(event_time: datetime, threshold: datetime) -> bool:
    """True when a reading is older than the watermark threshold."""
    return event_time < threshold


def split_late(batch: DataFrame, threshold: datetime) -> tuple[DataFrame, DataFrame]:
    """Split a micro-batch into (on_time, late) by event_time vs threshold."""
    on_time = batch.filter(F.col("event_time") >= F.lit(threshold))
    late = batch.filter(F.col("event_time") < F.lit(threshold))
    return on_time, late


def split_by_lateness(df: DataFrame, watermark_minutes: int
                      ) -> tuple[DataFrame, DataFrame]:
    """Split readings into (on_time, late) by arrival lag.

    A reading is late when it arrives more than ``watermark_minutes`` after
    its ``event_time`` (``ingestion_ts - event_time > watermark``). This
    mirrors Spark's watermark rule — ``max(event_time) - watermark`` —
    because on-time event times are ~ingestion time, so the two agree.
    Used by the native-sink streaming queries, which cannot run Python
    code per micro-batch.
    """
    lag_minutes = (
        F.unix_timestamp("ingestion_ts") - F.unix_timestamp("event_time")
    ) / 60.0
    on_time = df.filter(lag_minutes <= watermark_minutes)
    late = df.filter(lag_minutes > watermark_minutes)
    return on_time, late


def window_start(event_time: datetime, window_minutes: int) -> datetime:
    """Floor a timestamp to its tumbling-window start (pure helper, tested)."""
    epoch = int(event_time.timestamp())
    floored = epoch - (epoch % (window_minutes * 60))
    return datetime.fromtimestamp(floored, tz=event_time.tzinfo)


def gold_aggregates(bronze: DataFrame, window: str = "5 minutes") -> DataFrame:
    """Windowed per-device aggregates over the bronze table.

    Returns one row per (window, device) with count, mean/min/max
    temperature and mean humidity. Recomputed from bronze for the windows
    touched by a batch, so replays converge to the same result.
    """
    windowed = bronze.groupBy(
        F.window(F.col("event_time"), window).alias("w"),
        F.col("device_id"),
    ).agg(
        F.count("*").alias("reading_count"),
        F.avg("temperature_c").alias("avg_temperature_c"),
        F.avg("humidity_pct").alias("avg_humidity_pct"),
        F.min("temperature_c").alias("min_temperature_c"),
        F.max("temperature_c").alias("max_temperature_c"),
    )
    return windowed.select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "device_id",
        "reading_count",
        "avg_temperature_c",
        "avg_humidity_pct",
        "min_temperature_c",
        "max_temperature_c",
    )

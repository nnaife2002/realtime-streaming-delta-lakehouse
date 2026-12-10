"""Tests for the streaming transformations.

Pure helpers are tested directly; DataFrame functions run against the
session-scoped local Spark fixture in conftest.py.
"""

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.transforms import (
    gold_aggregates,
    is_late,
    parse_readings,
    split_late,
    watermark_threshold,
    window_start,
)


def test_watermark_threshold():
    max_ts = datetime(2026, 12, 10, 20, 40, tzinfo=timezone.utc)
    assert watermark_threshold(max_ts, 10) == datetime(
        2026, 12, 10, 20, 30, tzinfo=timezone.utc)


def test_is_late_boundary():
    threshold = datetime(2026, 12, 10, 20, 30, tzinfo=timezone.utc)
    assert is_late(datetime(2026, 12, 10, 20, 29, 59, tzinfo=timezone.utc),
                   threshold) is True
    assert is_late(datetime(2026, 12, 10, 20, 30, tzinfo=timezone.utc),
                   threshold) is False


def test_window_start_floors_to_five_minutes():
    ts = datetime(2026, 12, 10, 20, 43, 27, tzinfo=timezone.utc)
    assert window_start(ts, 5) == datetime(2026, 12, 10, 20, 40, tzinfo=timezone.utc)


def _kafka_frame(spark, payloads: list[dict], tmp_path):
    """Build a Kafka-style frame (single ``value`` JSON string column).

    Written via ``spark.read.json`` from a temp file rather than
    ``createDataFrame`` so the tests never need an executor Python worker
    (those cannot start in some sandboxed environments — see README).
    """
    path = tmp_path / "kafka.json"
    with open(path, "w", encoding="utf-8") as fh:
        for p in payloads:
            fh.write(json.dumps({"value": json.dumps(p)}) + "\n")
    return spark.read.json(str(path)).select(F.col("value").cast("string"))


def _bronze_frame(spark, rows: list[dict], tmp_path):
    """Build a typed bronze frame from explicit rows (incl. ingestion_ts)."""
    path = tmp_path / "bronze.json"
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
    from pyspark.sql.types import StructField, StructType, TimestampType
    from src.transforms import READING_SCHEMA, parse_typed

    # NB: StructType.add mutates in place, so build a new schema instead
    # of adding ingestion_ts to the shared READING_SCHEMA.
    schema = StructType(list(READING_SCHEMA.fields)
                        + [StructField("ingestion_ts", TimestampType())])
    typed = spark.read.schema(schema).json(str(path))
    return parse_typed(typed)


def _reading(device, seq, minute, temp=20.0, hum=50.0):
    return {
        "event_id": f"{device}-{seq:06d}",
        "device_id": device,
        "event_time": f"2026-12-10T20:{minute:02d}:00Z",
        "temperature_c": temp,
        "humidity_pct": hum,
        "late": False,
    }


def test_parse_readings_returns_typed_rows(spark, tmp_path):
    payloads = [_reading("sensor-01", 1, 40), _reading("sensor-02", 1, 41)]
    parsed = parse_readings(_kafka_frame(spark, payloads, tmp_path))
    assert parsed.count() == 2
    row = parsed.filter(F.col("event_id") == "sensor-01-000001").collect()[0]
    assert row["device_id"] == "sensor-01"
    assert row["temperature_c"] == 20.0
    assert isinstance(row["event_time"], datetime)


def test_parse_readings_drops_malformed_rows(spark, tmp_path):
    good = _reading("sensor-01", 1, 40)
    path = tmp_path / "mixed.json"
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps({"value": json.dumps(good)}) + "\n")
        fh.write(json.dumps({"value": "{not json"}) + "\n")
        fh.write(json.dumps({"value": json.dumps({"device_id": "x"})}) + "\n")
    raw = spark.read.json(str(path)).select(F.col("value").cast("string"))
    parsed = parse_readings(raw)
    assert parsed.count() == 1


def test_split_late_separates_by_threshold(spark, tmp_path):
    payloads = [_reading("sensor-01", 1, 10), _reading("sensor-01", 2, 40)]
    parsed = parse_readings(_kafka_frame(spark, payloads, tmp_path))
    threshold = datetime(2026, 12, 10, 20, 30, tzinfo=timezone.utc)
    on_time, late = split_late(parsed, threshold)
    assert on_time.count() == 1
    assert late.count() == 1
    assert late.collect()[0]["event_id"] == "sensor-01-000001"


def test_split_by_lateness_uses_arrival_lag(spark, tmp_path):
    from src.transforms import split_by_lateness

    rows = [
        {**_reading("sensor-01", 1, 40),
         "ingestion_ts": "2026-12-10T20:41:00Z"},   # 1 min lag -> on time
        {**_reading("sensor-01", 2, 10),
         "ingestion_ts": "2026-12-10T20:41:00Z"},   # 31 min lag -> late
    ]
    frame = _bronze_frame(spark, rows, tmp_path)
    on_time, late = split_by_lateness(frame, 10)
    assert on_time.count() == 1
    assert late.count() == 1
    assert late.collect()[0]["event_id"] == "sensor-01-000002"


def test_gold_aggregates_group_by_window_and_device(spark, tmp_path):
    payloads = [
        _reading("sensor-01", 1, 40, temp=20.0),
        _reading("sensor-01", 2, 41, temp=22.0),
        _reading("sensor-02", 1, 40, temp=30.0),
        _reading("sensor-01", 3, 46, temp=24.0),  # next 5-minute window
    ]
    parsed = parse_readings(_kafka_frame(spark, payloads, tmp_path))
    agg = gold_aggregates(parsed, "5 minutes").collect()
    assert len(agg) == 3
    first = [r for r in agg
             if r["device_id"] == "sensor-01"
             and r["window_start"] == datetime(2026, 12, 10, 20, 40)][0]
    assert first["reading_count"] == 2
    assert first["avg_temperature_c"] == 21.0
    assert first["min_temperature_c"] == 20.0
    assert first["max_temperature_c"] == 22.0

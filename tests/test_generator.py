"""Tests for the sensor feed generator (pure Python, no Kafka needed)."""

import json
from datetime import datetime, timezone

from src.config import load_config, validate_config
from src.generator import SensorFeed, build_reading, isoformat


def _cfg(tmp_path):
    cfg = load_config()
    validate_config(cfg)
    return cfg


def test_build_reading_schema_and_event_id():
    reading = build_reading(
        device_id="sensor-01", seq=7,
        event_time=datetime(2026, 12, 10, 20, 40, 0, tzinfo=timezone.utc),
        temperature_c=22.44, humidity_pct=55.06, late=False,
    )
    assert reading["event_id"] == "sensor-01-000007"
    assert reading["device_id"] == "sensor-01"
    assert reading["event_time"] == "2026-12-10T20:40:00Z"
    assert reading["temperature_c"] == 22.4
    assert reading["humidity_pct"] == 55.1
    assert reading["late"] is False
    json.dumps(reading)  # must be JSON-serialisable for Kafka


def test_feed_is_reproducible_from_seed():
    cfg = _cfg(None)
    first = [SensorFeed(cfg, seed=42).next()[0] for _ in range(50)]
    second = [SensorFeed(cfg, seed=42).next()[0] for _ in range(50)]
    # event_time is stamped from the wall clock, so compare everything else:
    # device order, sequence numbers, late flags and measurements must match.
    def strip(r):
        return {k: v for k, v in r.items() if k != "event_time"}

    assert [strip(r) for r in first] == [strip(r) for r in second]


def test_feed_event_ids_are_unique_per_device():
    cfg = _cfg(None)
    feed = SensorFeed(cfg, seed=7)
    seen: dict[str, set[str]] = {}
    for _ in range(300):
        reading, is_duplicate = feed.next()
        if is_duplicate:
            continue
        seen.setdefault(reading["device_id"], set()).add(reading["event_id"])
    for device, ids in seen.items():
        # One unique event_id per sequence number, per device.
        seqs = sorted(int(event_id.rsplit("-", 1)[1]) for event_id in ids)
        assert seqs == list(range(1, len(seqs) + 1)), device


def test_feed_duplicates_are_exact_resends():
    cfg = _cfg(None)
    feed = SensorFeed(cfg, seed=123)
    produced: dict[str, dict] = {}
    duplicates = 0
    for _ in range(500):
        reading, is_duplicate = feed.next()
        if is_duplicate:
            duplicates += 1
            assert reading == produced[reading["event_id"]]
        else:
            produced[reading["event_id"]] = reading
    # With a 3% duplicate rate over 500 draws we expect some duplicates.
    assert duplicates > 0


def test_feed_late_readings_are_in_the_past():
    cfg = _cfg(None)
    feed = SensorFeed(cfg, seed=99)
    late_seen = 0
    for _ in range(500):
        reading, is_duplicate = feed.next()
        if is_duplicate:
            continue
        if reading["late"]:
            late_seen += 1
            event_time = datetime.fromisoformat(
                reading["event_time"].replace("Z", "+00:00"))
            age = (datetime.now(timezone.utc) - event_time).total_seconds() / 60
            assert 11 <= age <= 31  # configured late window, plus runtime skew
    assert late_seen > 0


def test_isoformat_is_utc_zulu():
    dt = datetime(2026, 12, 10, 20, 40, 0, tzinfo=timezone.utc)
    assert isoformat(dt) == "2026-12-10T20:40:00Z"

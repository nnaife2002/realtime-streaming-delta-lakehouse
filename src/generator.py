"""Simulated IoT sensor feed producer.

Generates deterministic sensor readings and publishes them to Kafka as JSON.
The feed is deliberately realistic about the failure modes a streaming
pipeline has to survive:

* **Duplicates** — a small fraction of sends are exact re-sends of an
  earlier event (same ``event_id``), as happens when a producer retries.
* **Late data** — a small fraction of readings carry an ``event_time`` that
  is minutes in the past, as happens with flaky device connectivity.

Every send is recorded in a manifest (JSONL) so the recovery demo can prove
exactly-once delivery: produced unique events vs rows landed in Delta.

Event schema::

    {
      "event_id": "sensor-01-000123",   # device_id + per-device sequence
      "device_id": "sensor-01",
      "event_time": "2026-12-10T20:40:00.123Z",   # ISO 8601 UTC
      "temperature_c": 22.4,
      "humidity_pct": 55.1,
      "late": false
    }

Usage::

    python -m src.generator --count 500 --rate 10
    python -m src.generator --count 100 --dry-run   # print, don't send
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import load_config, resolve_path, validate_config  # noqa: E402


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def isoformat(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def build_reading(device_id: str, seq: int, event_time: datetime,
                  temperature_c: float, humidity_pct: float,
                  late: bool) -> dict:
    """Build one reading. ``event_id`` is deterministic per device+sequence,
    which is what makes producer retries safe to deduplicate downstream."""
    return {
        "event_id": f"{device_id}-{seq:06d}",
        "device_id": device_id,
        "event_time": isoformat(event_time),
        "temperature_c": round(temperature_c, 1),
        "humidity_pct": round(humidity_pct, 1),
        "late": late,
    }


class SensorFeed:
    """Stateful generator: per-device sequence numbers, duplicate re-sends
    and late readings, all reproducible from a seed."""

    def __init__(self, cfg: dict, seed: int | None = None):
        gen = cfg["generator"]
        self.devices: list[str] = list(gen["devices"])
        self.temp_low, self.temp_high = (float(v) for v in gen["temperature_range"])
        self.hum_low, self.hum_high = (float(v) for v in gen["humidity_range"])
        self.duplicate_rate = float(gen["duplicate_rate"])
        self.late_rate = float(gen["late_rate"])
        self.late_min = int(gen["late_min_minutes"])
        self.late_max = int(gen["late_max_minutes"])
        self.rng = random.Random(seed)
        self._seq = {device: 0 for device in self.devices}
        self._history: list[dict] = []

    def next(self) -> tuple[dict, bool]:
        """Return ``(reading, is_duplicate)``."""
        if self._history and self.rng.random() < self.duplicate_rate:
            # Exact re-send of an earlier event (producer retry).
            return dict(self.rng.choice(self._history)), True

        device = self.rng.choice(self.devices)
        self._seq[device] += 1
        now = utcnow()
        late = self.rng.random() < self.late_rate
        if late:
            lag = timedelta(minutes=self.rng.randint(self.late_min, self.late_max))
            event_time = now - lag
        else:
            # Small jitter so readings are not all stamped on the same instant.
            event_time = now - timedelta(milliseconds=self.rng.randint(0, 900))
        reading = build_reading(
            device_id=device,
            seq=self._seq[device],
            event_time=event_time,
            temperature_c=self.rng.uniform(self.temp_low, self.temp_high),
            humidity_pct=self.rng.uniform(self.hum_low, self.hum_high),
            late=late,
        )
        self._history.append(reading)
        return reading, False


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulated IoT sensor feed -> Kafka")
    parser.add_argument("--config", default=None, help="Path to config YAML")
    parser.add_argument("--count", type=int, default=0,
                        help="Number of readings to send (0 = run until stopped)")
    parser.add_argument("--rate", type=float, default=None,
                        help="Readings per second (default: from config)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random seed for reproducible runs")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print readings to stdout instead of sending to Kafka")
    parser.add_argument("--to-dir", default=None,
                        help="Write readings as JSON files into this directory "
                             "(local alternative to Kafka; see README)")
    parser.add_argument("--file-batch-size", type=int, default=50,
                        help="Readings per file in --to-dir mode")
    parser.add_argument("--manifest", default=None,
                        help="Manifest path (default: from config)")
    parser.add_argument("--no-manifest", action="store_true",
                        help="Do not write a manifest file")
    return parser.parse_args(argv)


class FileSink:
    """Write readings as JSON files, one file per batch.

    Files are written to a temp name and atomically renamed, so a streaming
    file source only ever sees complete files. Used by the local
    alternative to Kafka (``--to-dir``)."""

    def __init__(self, out_dir: str | Path, batch_size: int = 50):
        self.out_dir = Path(out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.batch_size = batch_size
        self.buffer: list[dict] = []
        self.file_no = 0
        self.prefix = f"{int(time.time())}-{os.getpid()}"

    def send(self, reading: dict) -> None:
        self.buffer.append(reading)
        if len(self.buffer) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buffer:
            return
        self.file_no += 1
        tmp = self.out_dir / f".readings-{self.prefix}-{self.file_no:05d}.json.tmp"
        final = self.out_dir / f"readings-{self.prefix}-{self.file_no:05d}.json"
        with open(tmp, "w", encoding="utf-8") as fh:
            for reading in self.buffer:
                fh.write(json.dumps(reading) + "\n")
        os.replace(tmp, final)
        self.buffer = []

    def close(self) -> None:
        self.flush()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_config(args.config)
    validate_config(cfg)

    kafka_cfg = cfg["kafka"]
    rate = args.rate if args.rate is not None else float(cfg["generator"]["readings_per_second"])
    interval = 1.0 / rate if rate > 0 else 0.0

    producer = None
    file_sink = None
    if args.to_dir:
        file_sink = FileSink(args.to_dir, batch_size=args.file_batch_size)
    elif not args.dry_run:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=kafka_cfg["bootstrap_servers"],
            acks="all",                 # wait for full ISR acknowledgement
            enable_idempotence=True,    # no duplicates from producer retries
            retries=5,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    manifest_path: Path | None = None
    manifest_fh = None
    if not args.no_manifest:
        manifest_path = (Path(args.manifest) if args.manifest
                         else resolve_path(cfg, "paths", "manifest"))
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_fh = open(manifest_path, "a", encoding="utf-8")

    feed = SensorFeed(cfg, seed=args.seed)
    topic = kafka_cfg["topic"]
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            reading, is_duplicate = feed.next()
            if args.dry_run:
                print(json.dumps(reading), flush=True)
            elif file_sink is not None:
                file_sink.send(reading)
            else:
                assert producer is not None
                producer.send(topic, value=reading)
                if (sent + 1) % 100 == 0:
                    producer.flush()
            if manifest_fh is not None:
                manifest_fh.write(json.dumps({
                    "event_id": reading["event_id"],
                    "device_id": reading["device_id"],
                    "event_time": reading["event_time"],
                    "late": reading["late"],
                    "duplicate_send": is_duplicate,
                    "send_no": sent + 1,
                }) + "\n")
                manifest_fh.flush()
            sent += 1
            if interval:
                time.sleep(interval)
    except KeyboardInterrupt:
        print("\nGenerator stopped by user.", file=sys.stderr)
    finally:
        if producer is not None:
            producer.flush()
            producer.close()
        if file_sink is not None:
            file_sink.close()
        if manifest_fh is not None:
            manifest_fh.close()

    destination = (f"directory '{args.to_dir}'" if file_sink is not None
                   else f"topic '{topic}'")
    print(f"Generator sent {sent} readings to {destination}"
          + (f" (manifest: {manifest_path})" if manifest_path else ""), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

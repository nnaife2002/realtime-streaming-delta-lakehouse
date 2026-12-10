"""Verify exactly-once delivery for the streaming lakehouse.

Compares the generator manifest (what was produced) with the Delta tables
(what landed) and checks:

1. No duplicates in bronze — every ``event_id`` appears at most once.
2. No loss — every unique event produced is in bronze or quarantine.
3. No double-counting — bronze + quarantine unique events == produced unique.
4. Quarantine only holds genuinely late events (flagged ``late`` by the
   generator).
5. Gold aggregates equal a recomputation from bronze, window by window.

Usage::

    python -m scripts.verify_counts [--config config/config.yaml]
    python scripts/verify_counts.py --manifest data/manifest.jsonl

Exits 0 when every check passes, 1 otherwise.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import load_config, resolve_path, validate_config  # noqa: E402


def read_manifest(path: Path) -> list[dict]:
    rows = []
    if not path.exists():
        return rows
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def read_delta(path: Path):
    """Read a Delta table to pandas; returns None when the table is absent."""
    from deltalake import DeltaTable

    if not path.exists():
        return None
    return DeltaTable(str(path)).to_pandas()


def verify(cfg: dict, manifest_path: Path | None = None) -> tuple[bool, dict]:
    """Run the checks. Returns (passed, report_dict)."""
    manifest = read_manifest(
        manifest_path or resolve_path(cfg, "paths", "manifest"))
    bronze = read_delta(resolve_path(cfg, "streaming", "bronze_table"))
    gold = read_delta(resolve_path(cfg, "streaming", "gold_table"))
    quarantine = read_delta(resolve_path(cfg, "streaming", "quarantine_table"))

    produced_sends = len(manifest)
    produced_unique = len({row["event_id"] for row in manifest})
    duplicate_sends = produced_sends - produced_unique
    late_unique = len({row["event_id"] for row in manifest if row["late"]})

    bronze_rows = 0 if bronze is None else len(bronze)
    bronze_unique = 0 if bronze is None else int(bronze["event_id"].nunique())
    quarantine_rows = 0 if quarantine is None else len(quarantine)
    quarantine_unique = (
        0 if quarantine is None else int(quarantine["event_id"].nunique()))
    quarantined_ids = (
        set() if quarantine is None else set(quarantine["event_id"]))
    late_ids = {row["event_id"] for row in manifest if row["late"]}
    gold_windows = 0 if gold is None else len(gold)

    checks: dict[str, bool] = {}
    checks["no_duplicates_in_bronze"] = bronze_rows == bronze_unique
    checks["no_loss"] = bronze_unique + quarantine_unique == produced_unique
    checks["quarantine_only_late"] = quarantined_ids <= late_ids
    checks["duplicates_were_sent"] = duplicate_sends > 0

    # Gold must equal a recomputation from bronze.
    gold_matches = None
    if bronze is not None and gold is not None and not bronze.empty:
        import pandas as pd

        b = bronze.copy()
        b["event_time"] = pd.to_datetime(b["event_time"])
        b["window_start"] = b["event_time"].dt.floor("5min")
        recomputed = (
            b.groupby(["window_start", "device_id"])
            .agg(reading_count=("event_id", "count"),
                 avg_temperature_c=("temperature_c", "mean"),
                 avg_humidity_pct=("humidity_pct", "mean"))
            .reset_index()
        )
        g = gold.copy()
        g["window_start"] = pd.to_datetime(g["window_start"])
        merged = recomputed.merge(
            g[["window_start", "device_id", "reading_count",
               "avg_temperature_c", "avg_humidity_pct"]],
            on=["window_start", "device_id"],
            suffixes=("_recomputed", "_gold"),
        )
        gold_matches = (
            len(merged) == len(recomputed) == len(g)
            and (merged["reading_count_recomputed"]
                 == merged["reading_count_gold"]).all()
            and (abs(merged["avg_temperature_c_recomputed"]
                     - merged["avg_temperature_c_gold"]) < 1e-6).all()
            and (abs(merged["avg_humidity_pct_recomputed"]
                     - merged["avg_humidity_pct_gold"]) < 1e-6).all()
        )
    checks["gold_matches_bronze_recompute"] = bool(gold_matches)

    report = {
        "produced_sends": produced_sends,
        "produced_unique_events": produced_unique,
        "duplicate_sends": duplicate_sends,
        "late_flagged_unique": late_unique,
        "bronze_rows": bronze_rows,
        "bronze_unique_events": bronze_unique,
        "quarantine_rows": quarantine_rows,
        "quarantine_unique_events": quarantine_unique,
        "gold_windows": gold_windows,
        "checks": checks,
    }
    return all(checks.values()), report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Verify exactly-once delivery")
    parser.add_argument("--config", default=None, help="Path to config YAML")
    parser.add_argument("--manifest", default=None, help="Manifest path override")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_config(args.config)
    validate_config(cfg)
    manifest = Path(args.manifest) if args.manifest else None

    passed, report = verify(cfg, manifest)
    print("=== Exactly-once verification ===")
    for key in ("produced_sends", "produced_unique_events", "duplicate_sends",
                "late_flagged_unique", "bronze_rows", "bronze_unique_events",
                "quarantine_rows", "quarantine_unique_events", "gold_windows"):
        print(f"  {key}: {report[key]}")
    print("--- checks ---")
    for name, ok in report["checks"].items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    print(f"RESULT: {'PASS — exactly-once holds' if passed else 'FAIL'}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Live dashboard for the streaming lakehouse.

Reads the gold Delta table directly (no Spark needed — the ``deltalake``
package reads Delta logs natively) and renders a live terminal view with
``rich``: per-device 5-minute window aggregates, bronze row count, and
quarantine count. Refreshes every few seconds until stopped.

Usage::

    python -m src.dashboard            # live view, refresh every 5s
    python -m src.dashboard --once     # print one snapshot and exit
    python -m src.dashboard --refresh 2
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import load_config, resolve_path, validate_config  # noqa: E402


def _read_delta(path: Path):
    """Read a Delta table into a pandas DataFrame (empty if it has no rows)."""
    from deltalake import DeltaTable

    if not path.exists():
        return None
    table = DeltaTable(str(path))
    return table.to_pandas()


def snapshot(cfg: dict) -> dict:
    """Collect the current state of bronze / gold / quarantine tables."""
    bronze = _read_delta(resolve_path(cfg, "streaming", "bronze_table"))
    gold = _read_delta(resolve_path(cfg, "streaming", "gold_table"))
    quarantine = _read_delta(resolve_path(cfg, "streaming", "quarantine_table"))
    return {
        "bronze_rows": 0 if bronze is None else len(bronze),
        "bronze_unique_events": (
            0 if bronze is None else int(bronze["event_id"].nunique())
        ),
        "gold_windows": 0 if gold is None else len(gold),
        "quarantine_rows": 0 if quarantine is None else len(quarantine),
        "gold": gold,
    }


def render_once(cfg: dict) -> None:
    """Print a single snapshot of the pipeline state."""
    from rich.console import Console
    from rich.table import Table

    console = Console()
    snap = snapshot(cfg)
    console.print(
        f"[bold]Bronze rows:[/bold] {snap['bronze_rows']} "
        f"(unique events: {snap['bronze_unique_events']})   "
        f"[bold]Gold windows:[/bold] {snap['gold_windows']}   "
        f"[bold]Quarantined late rows:[/bold] {snap['quarantine_rows']}"
    )
    gold = snap["gold"]
    if gold is None or gold.empty:
        console.print("[dim]No gold aggregates yet — start the stream job.[/dim]")
        return
    table = Table(title="Gold aggregates — latest 5-minute windows per device")
    for col in ("window_start", "window_end", "device_id", "reading_count",
                "avg_temperature_c", "avg_humidity_pct",
                "min_temperature_c", "max_temperature_c"):
        table.add_column(col)
    latest = gold.sort_values("window_start").tail(15)
    for _, row in latest.iterrows():
        table.add_row(*[str(row[c]) for c in (
            "window_start", "window_end", "device_id", "reading_count",
            "avg_temperature_c", "avg_humidity_pct",
            "min_temperature_c", "max_temperature_c")])
    console.print(table)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Live dashboard for the lakehouse")
    parser.add_argument("--config", default=None, help="Path to config YAML")
    parser.add_argument("--refresh", type=float, default=5.0,
                        help="Refresh interval in seconds (live mode)")
    parser.add_argument("--once", action="store_true",
                        help="Print one snapshot and exit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_config(args.config)
    validate_config(cfg)

    if args.once:
        render_once(cfg)
        return 0

    from rich.console import Console

    console = Console()
    console.print("Live dashboard — Ctrl-C to stop.", style="bold")
    try:
        while True:
            console.clear()
            render_once(cfg)
            time.sleep(args.refresh)
    except KeyboardInterrupt:
        console.print("\nDashboard stopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

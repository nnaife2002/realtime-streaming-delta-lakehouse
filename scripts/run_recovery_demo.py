"""Failure-and-recovery demo for the streaming lakehouse.

Scenario (the one hiring managers ask about in interviews):
the stream job is killed mid-run while the producer keeps sending, then the
job is restarted. The demo proves the pipeline loses nothing and duplicates
nothing.

Steps:
  1. (Optional --fresh) wipe Delta tables, checkpoints and the manifest.
  2. Start the generator (N events) and the stream job.
  3. Wait until bronze holds >= 50 rows, then SIGKILL the stream job —
     a hard crash, no graceful shutdown, no checkpoint flush.
  4. The generator keeps producing into Kafka while the consumer is down.
  5. Restart the stream job from the preserved checkpoint.
  6. Wait for catch-up, stop everything, and run the exactly-once
     verification (see scripts/verify_counts.py).

Usage::

    python -m scripts.run_recovery_demo --fresh --total 500 --rate 10 --seed 42

Results are printed and written to data/recovery_demo_results.md.
"""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import REPO_ROOT, load_config, resolve_path, validate_config  # noqa: E402
from scripts.verify_counts import verify  # noqa: E402


def _detect_java_home() -> str | None:
    if os.environ.get("JAVA_HOME"):
        return os.environ["JAVA_HOME"]
    java = shutil.which("java")
    if java:
        return str(Path(java).resolve().parents[1])
    for candidate in sorted(Path("/usr/lib/jvm").glob("*")):
        if (candidate / "bin" / "java").exists():
            return str(candidate)
    return None


def _kafka_is_up(bootstrap: str) -> bool:
    host, _, port = bootstrap.partition(":")
    import socket

    try:
        with socket.create_connection((host, int(port or 9092)), timeout=3):
            return True
    except OSError:
        return False


def _table_counts(cfg: dict) -> tuple[int, int]:
    from deltalake import DeltaTable

    def _count(key: str) -> int:
        path = resolve_path(cfg, "streaming", key)
        if not path.exists():
            return 0
        try:
            return len(DeltaTable(str(path)).to_pandas())
        except Exception:
            return 0

    return _count("bronze_table"), _count("quarantine_table")


def _wait_for(predicate, timeout: int, what: str, interval: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    print(f"TIMEOUT waiting for: {what}", flush=True)
    return False


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Failure-and-recovery demo")
    parser.add_argument("--config", default=None, help="Path to config YAML")
    parser.add_argument("--fresh", action="store_true",
                        help="Wipe Delta tables, checkpoints and manifest first")
    parser.add_argument("--total", type=int, default=500,
                        help="Total readings to produce")
    parser.add_argument("--rate", type=float, default=10.0,
                        help="Readings per second")
    parser.add_argument("--seed", type=int, default=42,
                        help="Generator seed (reproducible run)")
    parser.add_argument("--min-before-kill", type=int, default=50,
                        help="Bronze rows required before the crash is simulated")
    parser.add_argument("--source", choices=["kafka", "files"], default=None,
                        help="Streaming source (default: from config)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = load_config(args.config)
    validate_config(cfg)
    data_dir = REPO_ROOT / "data"

    if args.fresh:
        for sub in ("delta", "checkpoints", "incoming"):
            shutil.rmtree(data_dir / sub, ignore_errors=True)
        manifest = resolve_path(cfg, "paths", "manifest")
        if manifest.exists():
            manifest.unlink()
        print("Wiped previous Delta tables, checkpoints, input files and manifest.",
              flush=True)

    source = args.source or cfg["streaming"].get("source", "kafka")
    bootstrap = cfg["kafka"]["bootstrap_servers"]
    if source == "kafka" and not _kafka_is_up(bootstrap):
        print(f"Kafka is not reachable at {bootstrap}; trying start_kafka.sh ...",
              flush=True)
        env = dict(os.environ)
        if java_home := _detect_java_home():
            env["JAVA_HOME"] = java_home
        started = subprocess.run(
            ["bash", "scripts/start_kafka.sh"], cwd=REPO_ROOT, env=env)
        if started.returncode != 0 or not _kafka_is_up(bootstrap):
            print("ERROR: Kafka is not running. Start it with "
                  "./scripts/start_kafka.sh and re-run the demo.", file=sys.stderr)
            return 1

    env = dict(os.environ)
    if java_home := _detect_java_home():
        env["JAVA_HOME"] = java_home
        env["PATH"] = f"{java_home}/bin:{env['PATH']}"
    env["PYTHONPATH"] = str(REPO_ROOT)

    started_at = datetime.now(timezone.utc)
    timeline: list[str] = []

    def log(msg: str) -> None:
        line = f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] {msg}"
        timeline.append(line)
        print(line, flush=True)

    # --- start the generator (keeps producing through the crash) ----------
    gen_log = open(data_dir / "generator.log", "ab")
    gen_cmd = [sys.executable, "-m", "src.generator",
               "--count", str(args.total), "--rate", str(args.rate),
               "--seed", str(args.seed)]
    if source == "files":
        gen_cmd += ["--to-dir",
                    str(resolve_path(cfg, "streaming", "files_input_dir"))]
    generator = subprocess.Popen(
        gen_cmd,
        cwd=REPO_ROOT, env=env, stdout=gen_log, stderr=subprocess.STDOUT,
    )
    log(f"Generator started (pid {generator.pid}): "
        f"{args.total} readings at {args.rate}/s, seed {args.seed}, "
        f"source={source}")

    # --- start the stream job ----------------------------------------------
    stream_log_path = data_dir / "stream1.log"
    stream_log = open(stream_log_path, "ab")
    stream = subprocess.Popen(
        [sys.executable, "-m", "src.stream_job", "--source", source],
        cwd=REPO_ROOT, env=env, stdout=stream_log, stderr=subprocess.STDOUT,
    )
    log(f"Stream job started (pid {stream.pid}), log: {stream_log_path}")

    # --- wait for real progress, then kill the job hard ----------------------
    ok = _wait_for(
        lambda: _table_counts(cfg)[0] >= args.min_before_kill,
        timeout=300,
        what=f"bronze >= {args.min_before_kill} rows",
    )
    if not ok:
        print("Stream job made no progress; see data/stream1.log", file=sys.stderr)
        generator.kill()
        stream.kill()
        return 1
    bronze_before, _ = _table_counts(cfg)
    log(f"Bronze holds {bronze_before} rows — simulating a hard crash (SIGKILL).")
    stream.send_signal(signal.SIGKILL)
    stream.wait()
    log("Stream job killed. Generator keeps producing into Kafka...")

    # --- restart from the preserved checkpoint -------------------------------
    time.sleep(3)
    stream_log_path = data_dir / "stream2.log"
    stream_log = open(stream_log_path, "ab")
    stream = subprocess.Popen(
        [sys.executable, "-m", "src.stream_job", "--source", source],
        cwd=REPO_ROOT, env=env, stdout=stream_log, stderr=subprocess.STDOUT,
    )
    log(f"Stream job restarted (pid {stream.pid}), log: {stream_log_path}")

    # --- wait for the generator to finish, then for catch-up ------------------
    log("Waiting for the generator to finish producing ...")
    generator.wait()
    log("Generator finished. Waiting for the stream to catch up ...")

    def _gold_counts(cfg: dict) -> tuple[int, int]:
        """(gold windows present, windows expected from bronze)."""
        from scripts.verify_counts import read_delta

        bronze = read_delta(resolve_path(cfg, "streaming", "bronze_table"))
        gold = read_delta(resolve_path(cfg, "streaming", "gold_table"))
        gold_windows = 0 if gold is None else len(gold)
        if bronze is None or bronze.empty:
            return gold_windows, 0
        import pandas as pd

        b = bronze.copy()
        b["event_time"] = pd.to_datetime(b["event_time"])
        b["window_start"] = b["event_time"].dt.floor("5min")
        expected = int(b.groupby(["window_start", "device_id"]).ngroups)
        return gold_windows, expected

    def caught_up() -> bool:
        from scripts.verify_counts import read_manifest

        manifest = read_manifest(resolve_path(cfg, "paths", "manifest"))
        unique = len({row["event_id"] for row in manifest})
        bronze, quarantine = _table_counts(cfg)
        gold_windows, expected_windows = _gold_counts(cfg)
        # Gold is a complete-mode query over bronze, so it lags bronze:
        # it only converges once bronze is complete and gold has
        # re-aggregated it. Wait for both.
        return (unique > 0 and bronze + quarantine >= unique
                and expected_windows > 0 and gold_windows == expected_windows)

    ok = _wait_for(caught_up, timeout=600,
                   what="bronze+quarantine == produced unique and gold caught up")
    time.sleep(30)  # let the final gold micro-batch land
    stream.terminate()
    try:
        stream.wait(timeout=30)
    except subprocess.TimeoutExpired:
        stream.kill()
    log("Stream job stopped.")

    # --- verify ----------------------------------------------------------------
    passed, report = verify(cfg)
    finished_at = datetime.now(timezone.utc)

    results = data_dir / "recovery_demo_results.md"
    with open(results, "w", encoding="utf-8") as fh:
        fh.write("# Recovery demo results\n\n")
        fh.write(f"Run: {started_at.isoformat()} to {finished_at.isoformat()} "
                 f"(UTC)\n\n")
        fh.write(f"Config: {args.total} readings at {args.rate}/s, "
                 f"seed {args.seed}, watermark "
                 f"{cfg['streaming']['watermark']}, window "
                 f"{cfg['streaming']['window']}.\n\n")
        fh.write("## Timeline\n\n")
        fh.write("\n".join(f"- {line}" for line in timeline) + "\n\n")
        fh.write("## Counts\n\n")
        for key in ("produced_sends", "produced_unique_events", "duplicate_sends",
                    "late_flagged_unique", "bronze_rows", "bronze_unique_events",
                    "quarantine_rows", "quarantine_unique_events", "gold_windows"):
            fh.write(f"- {key}: {report[key]}\n")
        fh.write("\n## Checks\n\n")
        for name, ok_ in report["checks"].items():
            fh.write(f"- [{'x' if ok_ else ' '}] {name}\n")
        fh.write(f"\n**RESULT: {'PASS — exactly-once holds' if passed else 'FAIL'}**\n")

    print(f"\nResults written to {results}")
    for name, ok_ in report["checks"].items():
        print(f"  [{'PASS' if ok_ else 'FAIL'}] {name}")
    print(f"RESULT: {'PASS — exactly-once holds' if passed else 'FAIL'}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

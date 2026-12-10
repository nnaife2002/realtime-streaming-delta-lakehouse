# Realtime Streaming Delta Lakehouse

A real-time streaming pipeline with exactly-once guarantees: a simulated IoT
sensor feed streams into Kafka, Spark Structured Streaming consumes it with
watermarking and late-data handling, and lands it in Delta Lake — bronze raw
events plus streaming gold aggregates — with a failure-and-recovery demo that
proves nothing is lost or duplicated when the job is killed mid-run.

> **Personal portfolio project by Ike Emodi, Senior Data Engineer**
> (Azure Databricks, Delta Lake, PySpark). Built to demonstrate production
> streaming patterns, not as a commercial system.

## Architecture

```mermaid
flowchart LR
    GEN[Sensor feed generator\nPython, deterministic event_ids] -->|JSON over Kafka\nacks=all, idempotent producer| KAFKA[Apache Kafka 3.8\ntopic: sensor-readings\n3 partitions]
    GEN -->|local alternative| FILES[JSON files\ndata/incoming]
    KAFKA --> SPARK[Spark Structured Streaming\nwatermark 10 min, 5-min windows]
    FILES --> SPARK
    SPARK -->|on-time, watermarked\n+ dropDuplicates event_id| BRONZE[(Bronze Delta table\nappend, Delta streaming sink)]
    SPARK -->|late rows| QUAR[(Quarantine Delta table\nappend, Delta streaming sink)]
    BRONZE -->|Delta streaming source\nwindowed aggregates| GOLD[(Gold Delta table\ncomplete mode, Delta sink)]
    GOLD --> DASH[Live dashboard\nterminal view]
    SPARK --> CKPT[(Checkpoints\none per query)]
```

The three streaming queries are plain Spark/Delta sinks — no Python code
runs inside them (no `foreachBatch`, no UDFs), so the exactly-once logic
is entirely in Spark and Delta, not in driver callbacks.

## Exactly-once, end to end

| Layer | Guarantee |
|---|---|
| Producer | `acks=all` + idempotent producer; every reading carries a deterministic `event_id` (`device-seq`), so a retry is recognisable downstream. |
| Stream | The bronze query applies a watermark and `dropDuplicates(["event_id"])`, so a replayed micro-batch never creates a second row. |
| Bronze sink | Delta streaming sink in append mode, checkpointed — the file/Kafka source offsets and the dedupe state are tracked in the checkpoint, so a restart resumes exactly where the previous run stopped. |
| Gold sink | Delta streaming sink in complete mode over the bronze table: every trigger rewrites gold from bronze, so replays converge to the same table instead of duplicating windows. |
| Offsets | Each of the three queries (bronze, quarantine, gold) has its own checkpoint directory under the configured checkpoint location. |

## Late data

A reading is late when it arrives more than the watermark (10 minutes)
after its `event_time` — `ingestion_ts − event_time > 10 minutes`, which
mirrors Spark's watermark rule (`max(event_time) − watermark`) because
on-time event times are ~ingestion time. On-time rows go to bronze.
Late rows are **not** silently dropped — they go to a quarantine Delta
table with a `late_by_minutes` column, so late data is inspectable. Gold
aggregates are recomputed from bronze on every trigger, so
late-but-within-watermark data is still reflected.

The generator deliberately produces the failure modes a real pipeline must
survive: ~3% of sends are exact duplicate re-sends (same `event_id`), and
~5% of readings arrive 11–30 minutes late.

## Stack

| Component | Technology |
|---|---|
| Streaming | Apache Spark 3.5 Structured Streaming (PySpark) |
| Messaging | Apache Kafka 3.8 (KRaft mode, no ZooKeeper) |
| Storage | Delta Lake 3.2 (bronze / gold / quarantine tables) |
| Language | Python 3.11 / 3.12 |
| Tests | pytest (+ a local Spark session for transform tests) |
| CI | GitHub Actions (lint + tests + generator smoke test) |
| Dashboard | `deltalake` + `rich` terminal view (no Spark needed) |

## Quickstart

Prerequisites: Python 3.11+, Java 17 (for Spark), and either Docker (for
Kafka) or nothing at all (file-source mode).

```bash
git clone <repo-url>
cd realtime-streaming-delta-lakehouse
python -m venv .venv && .venv/bin/pip install -r requirements.txt
```

### Option A — with Kafka (the production path)

```bash
docker compose up -d          # single-node Kafka, KRaft mode
# or, without Docker:  KAFKA_HOME=/path/to/kafka ./scripts/start_kafka.sh

.venv/bin/python -m src.stream_job --source kafka &
.venv/bin/python -m src.generator --count 500 --rate 10 --seed 42
.venv/bin/python -m src.dashboard --once
```

### Option B — without Kafka (local file source)

The generator writes JSON files into `data/incoming/` and the stream job
reads them with Spark's file stream source. Identical exactly-once logic —
only the source changes. See [Running without Kafka](#running-without-kafka).

```bash
.venv/bin/python -m src.stream_job --source files &
.venv/bin/python -m src.generator --count 500 --rate 10 --seed 42 \
    --to-dir data/incoming
.venv/bin/python -m src.dashboard --once
```

## Failure-and-recovery demo

The demo kills the stream job mid-run with `SIGKILL` while the producer
keeps sending, restarts the job from its checkpoint, and then verifies
exactly-once delivery against the generator's manifest.

```bash
.venv/bin/python -m scripts.run_recovery_demo --fresh --total 500 \
    --rate 10 --seed 42 --source files   # or --source kafka
```

It prints the counts and writes `data/recovery_demo_results.md`. The
verification (`scripts/verify_counts.py`) checks five things:

1. No duplicate `event_id`s in bronze.
2. No loss — bronze + quarantine unique events == produced unique events.
3. Quarantine holds only genuinely late events.
4. Duplicate sends were actually produced (the dedup path was exercised).
5. Gold aggregates equal a recomputation from bronze, window by window.

### Recovery demo results

Recorded from a real run on 2026-12-10 (file source, 500 readings at
10/s, seed 42; full log in `data/recovery_demo_results.md` after running
the demo). The stream job was SIGKILLed once bronze held 235 rows, then
restarted from its checkpoints; the generator kept producing throughout.

| Metric | Value |
|---|---|
| Readings produced (sends) | 500 |
| Unique events produced | 493 |
| Duplicate sends (same `event_id`) | 7 |
| Late-flagged events | 23 |
| Bronze rows (unique events) | 470 |
| Quarantined late rows | 23 |
| Gold windows | 5 |
| **Result** | **PASS — exactly-once holds** |

All five verification checks passed: no duplicates in bronze, no loss
(bronze 470 + quarantine 23 = 493 produced unique), quarantine holds only
genuinely late events, duplicate sends were actually produced, and gold
aggregates equal a recomputation from bronze window by window.

## Running without Kafka

Kafka is the primary design (the stream job's `--source kafka` path, the
`docker-compose.yml`, and `scripts/start_kafka.sh`). The file source exists
for machines where a local Kafka broker is impractical — for example, this
project was verified on a memory-constrained VM where the Kafka broker
itself repeatedly died with `OutOfMemoryError: Java heap space` even with a
256 MB heap, while the host had under 200 MB of memory available. In that
environment the file source (`--source files`) runs the identical
watermarking, deduplication and recovery logic, and the recovery demo
passes against it. On any normal machine, use Kafka.

Two environment notes from verifying on that VM, both handled in code:

- **Delta jars**: `configure_spark_with_delta_pip` resolves the Delta jars
  from Maven Central at Spark start-up, which fails when the JVM cannot
  reach Maven (the sandbox proxy only serves Python/pip traffic). Run
  `python scripts/fetch_delta_jars.py` once to download the two jars into
  `.delta-jars/` (git-ignored); the session builder then puts them on the
  driver/executor classpaths directly. CI runs the fetch script too.
- **Python workers / `foreachBatch`**: in that sandboxed VM the JVM could
  not open TCP connections back to Python processes (the Python worker
  daemon never received a connection, and `foreachBatch` callbacks failed
  with `py4j.Py4JException: Error while sending a command`), even though
  JVM-only Spark and the Python→JVM gateway worked fine. The streaming
  job is therefore written with native Spark/Delta sinks only — no
  `foreachBatch`, no Python UDFs, no executor Python workers — and the
  tests build their input frames with `spark.read.json` instead of
  `createDataFrame` for the same reason. On a normal machine the
  `foreachBatch`/MERGE variant would also work, but the native-sink design
  is simpler and is what is verified here.

## Project layout

```text
├── config/config.yaml        # topics, rates, watermark, windows, paths
├── src/
│   ├── generator.py          # simulated IoT feed -> Kafka or JSON files
│   ├── stream_job.py         # Spark Structured Streaming job
│   ├── transforms.py         # parsing, watermark split, gold aggregates
│   ├── dashboard.py          # live terminal dashboard (deltalake + rich)
│   └── config.py             # YAML loading + validation
├── scripts/
│   ├── start_kafka.sh        # Docker Compose or local KRaft broker
│   ├── stop_kafka.sh
│   ├── fetch_delta_jars.py   # download Delta jars to .delta-jars/ (once)
│   ├── run_recovery_demo.py  # crash/restart demo + verification
│   └── verify_counts.py      # exactly-once checks vs the manifest
├── tests/                    # pytest: generator, config, transforms
├── docker-compose.yml        # single-node Kafka 3.8 (KRaft)
├── .github/workflows/ci.yml  # lint + tests + generator smoke test
└── Makefile                  # install / kafka-up / demo / test shortcuts
```

## Tests

```bash
.venv/bin/python -m pytest -q   # unit + Spark transform tests
.venv/bin/ruff check src scripts tests
```

The Spark transform tests use a session-scoped local Spark session and are
skipped automatically when no JVM is available. They build input frames
with `spark.read.json` (never `createDataFrame`) so they do not depend on
executor Python workers — see "Running without Kafka" above.

## Configuration

All tunables live in `config/config.yaml`: Kafka topic and partitions,
devices and reading ranges, duplicate/late rates, watermark (`10 minutes`),
window (`5 minutes`), trigger interval, checkpoint and table paths. Copy it
to `config/config.local.yaml` for machine-specific overrides — that file is
git-ignored and loaded in preference to `config.yaml`.

## License

MIT — see [LICENSE](LICENSE).

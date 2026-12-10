#!/usr/bin/env python3
"""Download the Delta Lake jars for local Spark runs (stdlib only).

``delta-spark``'s ``configure_spark_with_delta_pip`` resolves the Delta
jars from Maven Central at Spark start-up, which fails on machines where
the JVM cannot reach Maven. This script downloads the two jars once into
``.delta-jars/`` (git-ignored); the Spark session builder in
``src/stream_job.py`` (and the pytest fixtures) then puts them on the
driver/executor classpaths instead.

On GitHub Actions the Maven path works, but CI runs this script too so
local and CI behaviour match.

Usage:
    python scripts/fetch_delta_jars.py [--dir .delta-jars]
"""

import argparse
import sys
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DELTA_VERSION = "3.2.0"
JARS = {
    f"delta-spark_2.12-{DELTA_VERSION}.jar": (
        "https://repo1.maven.org/maven2/io/delta/"
        f"delta-spark_2.12/{DELTA_VERSION}/delta-spark_2.12-{DELTA_VERSION}.jar"
    ),
    f"delta-storage-{DELTA_VERSION}.jar": (
        "https://repo1.maven.org/maven2/io/delta/"
        f"delta-storage/{DELTA_VERSION}/delta-storage-{DELTA_VERSION}.jar"
    ),
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dir", default=str(PROJECT_ROOT / ".delta-jars"),
        help="Directory to download the jars into (default: .delta-jars/).",
    )
    args = parser.parse_args()

    out_dir = Path(args.dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    for name, url in JARS.items():
        dest = out_dir / name
        if dest.exists() and dest.stat().st_size > 0:
            print(f"Exists, skipping: {dest} ({dest.stat().st_size:,} bytes)")
            continue
        print(f"Downloading {url}")
        urllib.request.urlretrieve(url, dest)
        size = dest.stat().st_size
        if size == 0:
            dest.unlink()
            print(f"ERROR: empty download for {name}", file=sys.stderr)
            return 1
        print(f"Saved {dest} ({size:,} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

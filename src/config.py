"""Configuration loading for the streaming lakehouse.

Loads ``config/config.yaml`` (or ``config/config.local.yaml`` when it exists)
and exposes a small typed view over it. Paths in the YAML are relative to
the repository root.
"""

from __future__ import annotations

import os
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]


class ConfigError(ValueError):
    """Raised when required configuration is missing or invalid."""


def _load_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ConfigError(f"Config file {path} did not parse to a mapping")
    return data


def load_config(config_path: str | os.PathLike | None = None) -> dict:
    """Load configuration, preferring ``config.local.yaml`` when present."""
    if config_path is not None:
        path = Path(config_path)
        if not path.is_absolute():
            path = REPO_ROOT / path
        return _load_yaml(path)

    local = REPO_ROOT / "config" / "config.local.yaml"
    default = REPO_ROOT / "config" / "config.yaml"
    return _load_yaml(local if local.exists() else default)


def _require(cfg: dict, *keys: str) -> dict:
    node: dict = cfg
    for key in keys:
        if not isinstance(node, dict) or key not in node:
            raise ConfigError(f"Missing required config key: {'.'.join(keys)}")
        node = node[key]
    if not isinstance(node, dict):
        raise ConfigError(f"Config key {'.'.join(keys)} must be a mapping")
    return node


def validate_config(cfg: dict) -> None:
    """Validate the pieces the pipeline depends on. Raises ConfigError."""
    kafka = _require(cfg, "kafka")
    for key in ("bootstrap_servers", "topic", "partitions", "replication_factor"):
        if key not in kafka:
            raise ConfigError(f"Missing required config key: kafka.{key}")

    gen = _require(cfg, "generator")
    if not gen.get("devices"):
        raise ConfigError("generator.devices must list at least one device")
    for key in ("duplicate_rate", "late_rate"):
        rate = gen.get(key)
        if rate is None or not 0.0 <= float(rate) < 1.0:
            raise ConfigError(f"generator.{key} must be a rate in [0, 1)")

    streaming = _require(cfg, "streaming")
    for key in ("watermark", "window", "checkpoint_location",
                "bronze_table", "gold_table", "quarantine_table"):
        if key not in streaming:
            raise ConfigError(f"Missing required config key: streaming.{key}")


def resolve_path(cfg: dict, *keys: str) -> Path:
    """Resolve a path-valued config entry relative to the repo root."""
    node: dict = cfg
    for key in keys:
        node = node[key]
    path = Path(str(node))
    return path if path.is_absolute() else REPO_ROOT / path

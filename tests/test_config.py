"""Tests for configuration loading and validation."""

import copy

import pytest

from src.config import ConfigError, load_config, validate_config


def test_default_config_loads_and_validates():
    cfg = load_config()
    validate_config(cfg)
    assert cfg["kafka"]["topic"] == "sensor-readings"
    assert cfg["streaming"]["watermark"] == "10 minutes"
    assert cfg["streaming"]["window"] == "5 minutes"


def test_missing_kafka_key_raises():
    cfg = load_config()
    cfg = copy.deepcopy(cfg)
    del cfg["kafka"]["topic"]
    with pytest.raises(ConfigError, match="kafka.topic"):
        validate_config(cfg)


def test_empty_devices_raises():
    cfg = copy.deepcopy(load_config())
    cfg["generator"]["devices"] = []
    with pytest.raises(ConfigError, match="devices"):
        validate_config(cfg)


def test_out_of_range_rate_raises():
    cfg = copy.deepcopy(load_config())
    cfg["generator"]["duplicate_rate"] = 1.5
    with pytest.raises(ConfigError, match="duplicate_rate"):
        validate_config(cfg)


def test_missing_config_file_raises():
    with pytest.raises(FileNotFoundError):
        load_config("config/does-not-exist.yaml")

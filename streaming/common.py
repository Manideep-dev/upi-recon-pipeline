"""Shared helpers for the streaming project."""
import os

import yaml

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "config.yaml")


def load_config(path: str = CONFIG_PATH) -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f)
    # The failure test uses smaller micro-batches, so there are more moments to crash in.
    if os.environ.get("STREAM_MAX_EVENTS"):
        cfg["stream"]["max_events_per_batch"] = int(os.environ["STREAM_MAX_EVENTS"])
    return cfg


CLOCK_KEY = "clock"  # Kafka key of a clock tick; every other key is an rrn


def kafka_bootstrap() -> str:
    """Address of the broker, set in docker-compose.streaming.yml."""
    return os.environ["KAFKA_BOOTSTRAP"]

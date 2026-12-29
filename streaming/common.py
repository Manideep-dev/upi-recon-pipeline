"""Shared helpers for the streaming project."""
import os

import yaml

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "config.yaml")


def load_config(path: str = CONFIG_PATH) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def kafka_bootstrap() -> str:
    """Address of the broker, set in docker-compose.streaming.yml."""
    return os.environ["KAFKA_BOOTSTRAP"]

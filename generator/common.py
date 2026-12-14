"""Shared helpers for the synthetic data generators."""
import os

import yaml
from pyspark.sql import Column
from pyspark.sql import functions as F

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "config.yaml")

# A large prime: hash values are folded into [0, PRIME) and divided by it.
_PRIME = 1_000_000_007


def load_config(path: str = CONFIG_PATH) -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f)
    # Scale runs (D8) without editing the file: LEDGER_TOTAL_ROWS=5000000 overrides total_rows.
    if os.environ.get("LEDGER_TOTAL_ROWS"):
        cfg["ledger"]["total_rows"] = int(os.environ["LEDGER_TOTAL_ROWS"])
    return cfg


def uniform(seed: int, salt: str, key: str = "id") -> Column:
    """A repeatable "random" number in [0, 1) for each row.

    It is a hash of (row key, seed, salt), not rand(). So the same row always
    gets the same value, no matter how Spark splits the work. That is what
    makes the generator deterministic and reruns idempotent.
    The salt gives each column its own independent stream of numbers.
    key is the column that identifies the row ("id" in the ledger, "rrn" later).
    """
    return F.pmod(F.xxhash64(F.col(key), F.lit(seed), F.lit(salt)), F.lit(_PRIME)) / F.lit(_PRIME)

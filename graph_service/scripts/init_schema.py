#!/usr/bin/env python3
"""Create Neo4j constraints and indexes (idempotent). Waits for Neo4j to come up."""
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from m2.config import Settings  # noqa: E402
from m2.factory import create_store  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

if __name__ == "__main__":
    cfg = Settings.from_env()
    store = create_store(cfg)
    try:
        store.ensure_schema()
        print(f"schema ready on backend={store.backend}")
        print(store.stats())
    finally:
        store.close()

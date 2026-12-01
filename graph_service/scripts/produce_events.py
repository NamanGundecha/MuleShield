#!/usr/bin/env python3
"""Replay an events file into the Kafka topic (stand-in for M1's producer, for testing)."""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from m2.config import Settings  # noqa: E402
from m2.kafka_producer import produce_file  # noqa: E402

if __name__ == "__main__":
    cfg = Settings.from_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--file", default="data/sample_events.jsonl")
    ap.add_argument("--speed", type=float, default=0.0, help="0 = max speed, 1 = real time, N = Nx real time")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--bootstrap", default=cfg.kafka_bootstrap)
    ap.add_argument("--topic", default=cfg.kafka_topic)
    a = ap.parse_args()
    print(produce_file(a.file, a.bootstrap, a.topic, speed=a.speed, limit=a.limit))

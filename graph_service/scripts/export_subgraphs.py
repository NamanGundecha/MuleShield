#!/usr/bin/env python3
"""Offline subgraph export for M3 (detector prototypes) and M4 (training files).

    python scripts/export_subgraphs.py data/sample_events.jsonl --out results/subgraphs.jsonl \
        --hops 3 --window-minutes 60

One JSON line per transaction, each holding the 3-hop subgraph as it looked when that transaction
arrived (no future events). Needs no Docker, Kafka or Neo4j.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from m2.export import export_file  # noqa: E402

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("file")
    ap.add_argument("--out", default="results/subgraphs.jsonl")
    ap.add_argument("--hops", type=int, default=3)
    ap.add_argument("--window-minutes", type=float, default=60.0)
    ap.add_argument("--max-nodes", type=int, default=200)
    ap.add_argument("--limit", type=int)
    a = ap.parse_args()
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    print(export_file(a.file, a.out, hops=a.hops, window_minutes=a.window_minutes,
                      max_nodes=a.max_nodes, limit=a.limit))

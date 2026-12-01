#!/usr/bin/env python3
"""Ingest transaction events into the graph.

  --source kafka   consume the Kafka topic continuously (the real pipeline)
  --source file    load a .jsonl/.json/.csv/.parquet file straight into the graph (no Kafka needed)

  --ttl            also run the background TTL worker (run it in exactly one process)
"""
import argparse
import logging
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from dataclasses import replace  # noqa: E402

from m2.config import Settings  # noqa: E402
from m2.factory import create_store  # noqa: E402
from m2.pipeline import IngestPipeline, read_events_file  # noqa: E402
from m2.ttl import TTLWorker  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["kafka", "file"], default="kafka")
    ap.add_argument("--file", help="events file for --source file")
    ap.add_argument("--ttl", action="store_true", help="run the TTL worker in this process")
    ap.add_argument("--batch-size", type=int, help="override M2_BATCH_SIZE")
    args = ap.parse_args()

    cfg = Settings.from_env()
    if args.batch_size:
        cfg = replace(cfg, batch_size=args.batch_size)
    store = create_store(cfg)
    store.ensure_schema()

    ttl = None
    if args.ttl:
        ttl = TTLWorker(store)
        ttl.start()

    try:
        if args.source == "file":
            if not args.file:
                ap.error("--file is required with --source file")
            t0 = time.perf_counter()
            res = IngestPipeline(store).process_stream(read_events_file(args.file), batch_size=cfg.batch_size)
            dt = time.perf_counter() - t0
            print(f"ingested {args.file} in {dt:.2f}s: {res.as_dict()}")
            print(store.stats())
            return 0 if res.invalid == 0 else 2
        from m2.kafka_consumer import KafkaGraphConsumer

        KafkaGraphConsumer(store, cfg).run()
        return 0
    finally:
        if ttl:
            ttl.stop()
        store.close()


if __name__ == "__main__":
    sys.exit(main())

"""Tiny Kafka producer used by M2 for testing the consumer (replay a file into the topic).

M1 owns the real producer with replay-speed control. This one exists so M2 can test the
Kafka -> Neo4j path without waiting for M1, using the same topic, key (sender) and JSON format.
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Optional

from .models import to_epoch_ms
from .pipeline import read_events_file


def produce_file(
    path: str | Path,
    bootstrap: str,
    topic: str,
    speed: float = 0.0,
    limit: Optional[int] = None,
) -> dict:
    """Send every event in `path` to Kafka as JSON keyed by sender.

    speed = 0  -> as fast as possible
    speed = 1  -> real time, using the gaps between event timestamps
    speed = N  -> N times faster than real time
    Raw payloads are sent unvalidated on purpose, so malformed rows reach the DLQ path.
    """
    from confluent_kafka import Producer  # lazy import

    errors: list[str] = []

    def on_delivery(err, _msg) -> None:
        if err is not None:
            errors.append(str(err))

    prod = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5})
    sent = 0
    prev_ts: Optional[int] = None
    t_start = time.perf_counter()
    for raw in read_events_file(path):
        if limit is not None and sent >= limit:
            break
        if speed > 0:
            try:
                ts = to_epoch_ms(raw.get("timestamp"))
                if prev_ts is not None and ts > prev_ts:
                    time.sleep((ts - prev_ts) / 1000.0 / speed)
                prev_ts = ts
            except (ValueError, TypeError, ArithmeticError):
                pass
        key = str(raw.get("sender", "")) or None
        payload = json.dumps(raw, default=str).encode("utf-8")
        while True:
            try:
                prod.produce(topic, key=key, value=payload, callback=on_delivery)
                break
            except BufferError:  # local queue full on big files: let it drain, then retry
                prod.poll(1.0)
        prod.poll(0)
        sent += 1
    undelivered = prod.flush(30)
    return {
        "sent": sent,
        "delivery_errors": len(errors) + undelivered,
        "undelivered": undelivered,
        "seconds": round(time.perf_counter() - t_start, 2),
    }

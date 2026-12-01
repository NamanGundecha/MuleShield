"""Kafka -> graph consumer.

Delivery semantics: at-least-once. Offsets are committed only AFTER the batch is written to the
graph; replays after a crash are harmless because upserts are idempotent on txn_id.
Messages are keyed by sender account, so one account's events are ordered within a partition.
"""
from __future__ import annotations

import json
import logging
import signal
import time
from typing import Optional

from .config import Settings
from .pipeline import IngestPipeline, IngestStats
from .store_base import GraphStore

log = logging.getLogger("m2.kafka")


class KafkaGraphConsumer:
    def __init__(self, store: GraphStore, settings: Optional[Settings] = None):
        from confluent_kafka import Consumer, Producer  # lazy: file/memory mode needs no Kafka client

        self.settings = settings or store.settings
        s = self.settings
        self.consumer = Consumer(
            {
                "bootstrap.servers": s.kafka_bootstrap,
                "group.id": s.kafka_group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "max.poll.interval.ms": 300000,
            }
        )
        self.dlq_producer = Producer({"bootstrap.servers": s.kafka_bootstrap})
        self.pipeline = IngestPipeline(store, dlq=self._send_dlq)
        self.stats = IngestStats()
        self._stop = False
        self._dlq_errors: list[str] = []

    # ---- dead letter ---------------------------------------------------------------------
    def _dlq_delivered(self, err, _msg) -> None:
        if err is not None:
            self._dlq_errors.append(str(err))

    def _send_dlq(self, raw, reason: str) -> None:
        payload = raw if isinstance(raw, (bytes, str)) else json.dumps(raw, default=str)
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        while True:
            try:
                self.dlq_producer.produce(
                    self.settings.kafka_dlq_topic, value=payload,
                    headers=[("error", reason.encode("utf-8"))], callback=self._dlq_delivered,
                )
                break
            except BufferError:
                self.dlq_producer.poll(1.0)
        self.dlq_producer.poll(0)

    def stop(self, *_args) -> None:
        self._stop = True

    # ---- main loop -----------------------------------------------------------------------
    def run(self) -> IngestStats:
        s = self.settings
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.consumer.subscribe([s.kafka_topic])
        log.info("consuming %s from %s (group %s)", s.kafka_topic, s.kafka_bootstrap, s.kafka_group_id)
        last_report = time.time()
        try:
            while not self._stop:
                msgs = self.consumer.consume(num_messages=s.batch_size, timeout=1.0)
                if not msgs:
                    continue
                values, ok = [], []
                for m in msgs:
                    if m.error():
                        log.warning("kafka error: %s", m.error())
                        continue
                    values.append(m.value())
                    ok.append(m)
                if not values:
                    continue
                t0 = time.perf_counter()
                batch_stats = self.pipeline.process(values)
                # A dead-letter message that was not delivered must not be silently dropped: fail loudly
                # BEFORE committing, so the batch is re-read after restart (upserts are idempotent).
                if self.dlq_producer.flush(10) > 0 or self._dlq_errors:
                    raise RuntimeError(f"dead-letter delivery failed: {self._dlq_errors[:3] or 'timeout'}")
                self.consumer.commit(asynchronous=False)  # only after graph write AND DLQ delivery succeeded
                self.stats.add(batch_stats)
                if time.time() - last_report >= 10:
                    log.info(
                        "totals %s | last batch %d msgs in %.1f ms",
                        self.stats.as_dict(), len(values), (time.perf_counter() - t0) * 1000,
                    )
                    last_report = time.time()
        finally:
            self.dlq_producer.flush(5)
            self.consumer.close()
            log.info("consumer stopped; totals %s", self.stats.as_dict())
        return self.stats

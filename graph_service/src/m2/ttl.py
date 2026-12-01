"""Background TTL worker. Run it in exactly ONE process (the consumer) to keep a single deleter."""
from __future__ import annotations

import logging
import threading

from .store_base import GraphStore

log = logging.getLogger("m2.ttl")


class TTLWorker(threading.Thread):
    def __init__(self, store: GraphStore, interval_sec: float | None = None):
        super().__init__(daemon=True, name="m2-ttl")
        self.store = store
        self.interval = interval_sec if interval_sec is not None else store.settings.ttl_interval_sec
        self._stop_evt = threading.Event()

    def run(self) -> None:
        log.info("TTL worker started (every %.0fs, edge TTL %.1fh, account TTL %.0fd, clock=%s)",
                 self.interval, self.store.settings.edge_ttl_hours,
                 self.store.settings.account_ttl_days, self.store.settings.ttl_clock)
        while not self._stop_evt.wait(self.interval):
            try:
                res = self.store.expire()
                if res["edges_removed"] or res["nodes_removed"]:
                    log.info("expired %s", res)
            except Exception:  # noqa: BLE001 - never let the worker die
                log.exception("TTL pass failed")

    def stop(self) -> None:
        self._stop_evt.set()

"""Transport-independent ingestion: validate -> upsert -> dead-letter.

Kafka, files and the POST /events endpoint all go through IngestPipeline, so the logic that
matters is testable without a broker.
"""
from __future__ import annotations

import csv
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Optional, Union

from pydantic import ValidationError

from .models import TxnEvent
from .store_base import GraphStore

log = logging.getLogger("m2.pipeline")

DlqSink = Callable[[Union[bytes, str, dict], str], None]


@dataclass
class IngestStats:
    received: int = 0
    inserted: int = 0
    duplicates: int = 0
    invalid: int = 0
    errors: list[str] = field(default_factory=list)

    def add(self, other: "IngestStats") -> None:
        self.received += other.received
        self.inserted += other.inserted
        self.duplicates += other.duplicates
        self.invalid += other.invalid
        self.errors.extend(other.errors[: max(0, 20 - len(self.errors))])

    def as_dict(self) -> dict:
        return {
            "received": self.received,
            "inserted": self.inserted,
            "duplicates": self.duplicates,
            "invalid": self.invalid,
            "sample_errors": self.errors[:5],
        }


def parse_event(raw: Union[bytes, str, dict, TxnEvent]) -> TxnEvent:
    if isinstance(raw, TxnEvent):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        raw = json.loads(raw)
    return TxnEvent.model_validate(raw)


class IngestPipeline:
    def __init__(self, store: GraphStore, dlq: Optional[DlqSink] = None):
        self.store = store
        self.dlq = dlq

    def process(self, raws: Iterable[Union[bytes, str, dict, TxnEvent]]) -> IngestStats:
        stats = IngestStats()
        valid: list[TxnEvent] = []
        for raw in raws:
            stats.received += 1
            try:
                valid.append(parse_event(raw))
            except Exception as exc:  # noqa: BLE001 - parsing is pure; ANY failure means "bad message" -> DLQ
                stats.invalid += 1
                reason = str(exc).splitlines()[0][:200] if str(exc) else type(exc).__name__
                stats.errors.append(reason)
                if self.dlq:
                    self.dlq(raw if not isinstance(raw, TxnEvent) else raw.model_dump(), reason)
        if valid:
            # Keep per-account order when several events share a batch.
            valid.sort(key=lambda e: e.ts_ms)
            new = self.store.upsert_many(valid)
            stats.inserted += new
            stats.duplicates += len(valid) - new
        return stats

    def process_stream(self, raws: Iterable[Any], batch_size: int = 500) -> IngestStats:
        total = IngestStats()
        buf: list[Any] = []
        for raw in raws:
            buf.append(raw)
            if len(buf) >= batch_size:
                total.add(self.process(buf))
                buf = []
        if buf:
            total.add(self.process(buf))
        return total


# ---- file readers (for M1's dataset files, and for working without Kafka) ----------------
def read_events_file(path: Union[str, Path]) -> Iterator[dict]:
    p = Path(path)
    suffix = p.suffix.lower()
    if suffix == ".jsonl" or suffix == ".ndjson":
        with p.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    yield json.loads(line)
    elif suffix == ".json":
        data = json.loads(p.read_text(encoding="utf-8"))
        yield from (data if isinstance(data, list) else data["events"])
    elif suffix == ".csv":
        with p.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                yield {k: v for k, v in row.items() if v not in (None, "")}
    elif suffix == ".parquet":
        import pandas as pd  # optional dependency, only for parquet files

        for rec in pd.read_parquet(p).to_dict(orient="records"):
            yield {k: v for k, v in rec.items() if v is not None and v == v}  # drop None/NaN
    else:
        raise ValueError(f"unsupported file type: {suffix} (use .jsonl, .json, .csv or .parquet)")

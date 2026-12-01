"""Shared fixtures.

The store contract tests run on the in-memory backend always, and ALSO on a real Neo4j when
you opt in:   M2_TEST_NEO4J=1 NEO4J_URI=bolt://localhost:7687 pytest      (wipes the database!)
"""
import os
from dataclasses import replace
from pathlib import Path

import pytest

from m2.config import Settings
from m2.memory_store import MemoryGraphStore
from m2.models import TxnEvent
from m2.pipeline import IngestPipeline, read_events_file

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample_events.jsonl"
T0 = 1_793_000_000_000  # an arbitrary epoch-ms base for hand-built events
MIN = 60_000
HOUR = 3_600_000
DAY = 86_400_000

BACKENDS = ["memory"] + (["neo4j"] if os.environ.get("M2_TEST_NEO4J") == "1" else [])


def make_settings(**kw) -> Settings:
    base = Settings.from_env()
    return replace(base, ttl_clock="event", **kw)


@pytest.fixture(params=BACKENDS)
def store(request):
    cfg = make_settings(backend=request.param)
    if request.param == "memory":
        st = MemoryGraphStore(cfg)
    else:
        from m2.neo4j_store import Neo4jGraphStore

        st = Neo4jGraphStore(cfg)
        st.ensure_schema()
    st.clear()
    yield st
    st.clear()
    st.close()


@pytest.fixture
def mem():
    """A fresh in-memory store for tests that need custom settings via mem_factory."""
    return MemoryGraphStore(make_settings(backend="memory"))


@pytest.fixture
def mem_factory():
    return lambda **kw: MemoryGraphStore(make_settings(backend="memory", **kw))


@pytest.fixture
def sample_store(store):
    res = IngestPipeline(store).process_stream(read_events_file(SAMPLE))
    assert res.invalid == 0 and res.inserted == 105
    return store


_IPS: dict = {}


def _unique_ip(sender: str) -> str:
    n = _IPS.setdefault(sender, len(_IPS))
    return f"10.1.{n // 250}.{n % 250 + 1}"


def ev(txn, s, r, amount=100.0, t=T0, dev=None, ip=None, **kw) -> TxnEvent:
    """Hand-built event. Device and IP default to values unique per sender, so accounts are
    only connected when a test links them on purpose (shared dev=/ip=)."""
    return TxnEvent(
        txn_id=txn, sender=s, receiver=r, amount=amount, timestamp=t,
        device_id=dev or f"dev_{s}", ip=ip or _unique_ip(s), **kw,
    )


def node_ids(sg) -> set:
    return {n["id"] for n in sg["nodes"]}


def edge_pairs(sg, etype=None) -> set:
    return {(e["source"], e["target"]) for e in sg["edges"] if etype in (None, e["type"])}

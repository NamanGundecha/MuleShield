"""
MuleShield - Member 2 bridge (OPTIONAL, off by default).

Mirrors every payment the API scores into Member 2's graph service (graph_service/) and serves its
get_subgraph(sender, receiver, hops). The detectors still run on the in-memory NetworkX graph in
detect/; this adds the Kafka/Neo4j-ready graph layer next to it without changing any score.

    MULESHIELD_M2=off      (default) nothing changes
    MULESHIELD_M2=memory   Member 2's graph, in memory: no Docker needed
    MULESHIELD_M2=neo4j    Member 2's graph in Neo4j (needs `docker compose up -d neo4j` in graph_service/)

The bridge can never break scoring: any problem is logged and counted, and the payment still goes through.
"""
import logging
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODE = os.environ.get("MULESHIELD_M2", "off").strip().lower()
log = logging.getLogger("muleshield.m2")

_store = None
_error = None
_stats = {"ingested": 0, "rejected": 0}
_FIELDS = ("txn_id", "sender", "receiver", "amount", "device_id", "ip", "geo", "timestamp")


def enabled():
    return MODE in ("memory", "neo4j")


def _get_store():
    """Create the graph store on first use. Returns None if off or if it could not start."""
    global _store, _error
    if not enabled() or _error is not None:
        return None
    if _store is None:
        try:
            sys.path.insert(0, str(ROOT / "graph_service" / "src"))
            from dataclasses import replace
            from m2.config import Settings
            from m2.factory import create_store

            cfg = replace(Settings.from_env(), backend="neo4j" if MODE == "neo4j" else "memory")
            _store = create_store(cfg)
            _store.ensure_schema()
            log.info("Member 2 graph service ready (%s)", MODE)
        except Exception as exc:  # noqa: BLE001 - the demo must keep working
            _error = f"{type(exc).__name__}: {exc}"
            _store = None
            log.warning("Member 2 graph service unavailable, continuing without it: %s", _error)
    return _store


def ingest(ev):
    """Mirror one scored payment (the API's event dict) into the graph service."""
    store = _get_store()
    if store is None:
        return
    try:
        from m2.models import TxnEvent

        store.upsert_many([TxnEvent.model_validate({k: ev[k] for k in _FIELDS})])
        _stats["ingested"] += 1
    except Exception as exc:  # noqa: BLE001
        _stats["rejected"] += 1
        log.warning("graph service skipped %s: %s", ev.get("txn_id"), str(exc).splitlines()[0][:150])


def reset():
    store = _get_store()
    _stats.update(ingested=0, rejected=0)
    if store is not None:
        try:
            store.clear()
        except Exception as exc:  # noqa: BLE001
            log.warning("graph service reset failed: %s", exc)


def subgraph(sender, receiver=None, hops=3, window_minutes=None, max_nodes=None):
    """Member 2's get_subgraph. Raises RuntimeError (with a helpful message) if the service is not running."""
    if not enabled():
        raise RuntimeError("Member 2 graph service is off. Start the API with MULESHIELD_M2=memory")
    store = _get_store()
    if store is None:
        raise RuntimeError(f"Member 2 graph service could not start: {_error}")
    return store.get_subgraph(sender, receiver or sender, hops=hops, window_minutes=window_minutes, max_nodes=max_nodes)


def status():
    out = {"mode": MODE if enabled() else "off", **_stats}
    if _error:
        out["error"] = _error
    if _store is not None:
        out["backend"] = _store.backend
    return out

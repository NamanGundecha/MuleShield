"""Offline helpers for M3 and M4, who work on files first and the live graph later.

* `export_subgraphs`  replays an events file in time order through the in-memory graph and writes
  one subgraph per transaction. Each subgraph contains ONLY events up to and including that
  transaction (no future leakage), exactly what the live API would have returned at that moment.
* `to_networkx`       turns a subgraph dict into a networkx.MultiDiGraph (M3 uses NetworkX).
"""
from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any, Iterable, Optional

from .config import Settings
from .memory_store import MemoryGraphStore
from .pipeline import parse_event, read_events_file


def to_networkx(sg: dict):
    """subgraph dict -> networkx.MultiDiGraph (node attrs: type, hop, known + props; edge key = edge id)."""
    import networkx as nx  # lazy: only M3 users need it

    g = nx.MultiDiGraph(sender=sg["sender"], receiver=sg["receiver"], watermark_ms=sg["watermark_ms"])
    for n in sg["nodes"]:
        g.add_node(n["id"], type=n["type"], key=n["key"], hop=n["hop"], known=n["known"], **n["props"])
    for e in sg["edges"]:
        g.add_edge(e["source"], e["target"], key=e["id"], type=e["type"], **e["props"])
    return g


def export_subgraphs(
    events: Iterable[Any],
    out_path: str | Path,
    hops: int = 3,
    window_minutes: float = 60.0,
    max_nodes: int = 200,
    limit: Optional[int] = None,
    prune_every: int = 5000,
) -> dict:
    """Write JSONL: {"txn_id","timestamp","sender","receiver","subgraph"} per transaction.

    Events are sorted by timestamp first, so the output does not depend on file order.
    Invalid rows are skipped and counted.
    """
    cfg = replace(
        Settings(),
        backend="memory",
        max_hops=max(hops, 1),
        max_nodes=max_nodes,
        edge_ttl_hours=window_minutes / 60.0,
        ttl_clock="event",
    )
    store = MemoryGraphStore(cfg)

    parsed, invalid = [], 0
    for raw in events:
        try:
            parsed.append(parse_event(raw))
        except (ValueError, TypeError):
            invalid += 1
    parsed.sort(key=lambda e: (e.ts_ms, e.txn_id))
    if limit is not None:
        parsed = parsed[:limit]

    written = duplicates = 0
    with Path(out_path).open("w", encoding="utf-8") as fh:
        for i, ev in enumerate(parsed, start=1):
            if not store.upsert(ev):
                duplicates += 1
                continue
            sg = store.get_subgraph(ev.sender, ev.receiver, hops=hops, window_minutes=window_minutes)
            fh.write(
                json.dumps(
                    {
                        "txn_id": ev.txn_id,
                        "timestamp": ev.ts_ms,
                        "sender": ev.sender,
                        "receiver": ev.receiver,
                        "subgraph": sg,
                    },
                    separators=(",", ":"),
                )
                + "\n"
            )
            written += 1
            if i % prune_every == 0:
                store.expire()  # keeps memory bounded: edges older than the window can never be returned
    return {"written": written, "invalid": invalid, "duplicates": duplicates, "out": str(out_path)}


def export_file(path: str | Path, out_path: str | Path, **kw) -> dict:
    return export_subgraphs(read_events_file(path), out_path, **kw)

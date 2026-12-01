"""GraphStore interface + the backend-independent get_subgraph BFS.

Both backends implement only a few primitive operations (`_expand`, `_fetch_nodes`, ...).
The multi-hop traversal, window handling, and guard rails live here once, so the in-memory
backend (used in tests) exercises exactly the same logic that runs on top of Neo4j.
"""
from __future__ import annotations

import time
from abc import ABC, abstractmethod
from typing import Iterable, Optional

from .config import Settings
from .models import TxnEvent, uid, uid_key, uid_type


class GraphStore(ABC):
    backend = "abstract"

    def __init__(self, settings: Optional[Settings] = None):
        self.settings = settings or Settings()

    # ---- lifecycle ----------------------------------------------------------------------
    def ensure_schema(self) -> None:  # pragma: no cover - trivial default
        pass

    def close(self) -> None:  # pragma: no cover - trivial default
        pass

    @abstractmethod
    def ping(self) -> bool: ...

    @abstractmethod
    def clear(self) -> None: ...

    # ---- writes -------------------------------------------------------------------------
    @abstractmethod
    def upsert_many(self, events: Iterable[TxnEvent]) -> int:
        """Upsert events idempotently (by txn_id). Returns the number of NEW transactions."""

    def upsert(self, event: TxnEvent) -> bool:
        return self.upsert_many([event]) == 1

    # ---- reads --------------------------------------------------------------------------
    @abstractmethod
    def watermark(self) -> int:
        """Newest event timestamp (epoch ms) ingested so far; 0 when empty."""

    @abstractmethod
    def _expand(self, uids: list[str], since_ms: int, cap: int) -> list[dict]:
        """Edges touching any uid with ts >= since_ms, at most `cap` newest per uid.
        Each edge: {"id","source","target","type","props"}."""

    @abstractmethod
    def _fetch_nodes(self, uids: list[str]) -> dict[str, dict]:
        """uid -> {"type": ..., "props": {...}} for nodes that exist."""

    @abstractmethod
    def expire(self, now_ms: Optional[int] = None) -> dict:
        """Delete edges older than the edge TTL, then orphaned nodes / stale accounts."""

    @abstractmethod
    def stats(self) -> dict: ...

    def get_account(self, account_id: str) -> Optional[dict]:
        u = uid("Account", account_id)
        return self._fetch_nodes([u]).get(u)

    # ---- the API other members call -----------------------------------------------------
    def get_subgraph(
        self,
        sender: str,
        receiver: str,
        hops: int = 3,
        window_minutes: Optional[float] = None,
        max_nodes: Optional[int] = None,
        max_edges_per_node: Optional[int] = None,
    ) -> dict:
        t0 = time.perf_counter()
        cfg = self.settings
        hops = max(0, min(int(hops), cfg.max_hops))
        max_nodes = min(max_nodes or cfg.max_nodes, cfg.max_nodes)
        cap = min(max_edges_per_node or cfg.max_edges_per_node, cfg.max_edges_per_node)

        wm = self.watermark()
        since = 0
        if window_minutes is not None:
            ref = wm if cfg.ttl_clock == "event" else int(time.time() * 1000)
            since = max(0, int(ref - window_minutes * 60_000))

        seeds = [uid("Account", sender), uid("Account", receiver)]
        hop_of: dict[str, int] = {s: 0 for s in seeds}
        visited = set(seeds)
        edges: dict[str, dict] = {}
        frontier = list(dict.fromkeys(seeds))
        truncated = False
        capped = 0

        for h in range(1, hops + 1):
            if not frontier:
                break
            rows = self._expand(frontier, since, cap)
            uniq: dict[str, dict] = {}
            for e in rows:
                uniq.setdefault(e["id"], e)

            fset = set(frontier)
            incidence: dict[str, int] = {}
            for e in uniq.values():
                for end in (e["source"], e["target"]):
                    if end in fset:
                        incidence[end] = incidence.get(end, 0) + 1
            capped += sum(1 for c in incidence.values() if c >= cap)

            nxt: list[str] = []
            for e in uniq.values():
                for end in (e["source"], e["target"]):
                    if end in visited:
                        continue
                    if len(visited) >= max_nodes:
                        truncated = True
                        continue
                    visited.add(end)
                    hop_of[end] = h
                    nxt.append(end)
                if e["source"] in visited and e["target"] in visited:
                    edges[e["id"]] = e
            frontier = nxt

        # Final pass: the outermost nodes were never expanded, so edges *between* them (e.g. the
        # edge that closes a cycle) are still missing. Fetch them so the result is the induced
        # subgraph on the hop-limited node set.
        if hops > 0 and frontier:
            for e in self._expand(frontier, since, cap):
                if e["source"] in visited and e["target"] in visited:
                    edges.setdefault(e["id"], e)

        found = self._fetch_nodes(list(visited))
        nodes = []
        for u in visited:
            info = found.get(u)
            nodes.append(
                {
                    "id": u,
                    "type": uid_type(u),
                    "key": uid_key(u),
                    "hop": hop_of[u],
                    "known": info is not None,
                    "props": info["props"] if info else {},
                }
            )
        nodes.sort(key=lambda n: (n["hop"], n["id"]))
        edge_list = sorted(edges.values(), key=lambda e: (e["props"].get("ts", 0), e["id"]))

        return {
            "sender": sender,
            "receiver": receiver,
            "hops": hops,
            "window_minutes": window_minutes,
            "watermark_ms": wm,
            "nodes": nodes,
            "edges": edge_list,
            "meta": {
                "node_count": len(nodes),
                "edge_count": len(edge_list),
                "truncated": truncated,
                "capped_nodes": capped,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 3),
                "backend": self.backend,
            },
        }

    # ---- shared TTL helpers -------------------------------------------------------------
    def _cutoffs(self, now_ms: Optional[int]) -> tuple[int, int]:
        cfg = self.settings
        if now_ms is None:
            now_ms = self.watermark() if cfg.ttl_clock == "event" else int(time.time() * 1000)
        return (
            int(now_ms - cfg.edge_ttl_hours * 3_600_000),
            int(now_ms - cfg.account_ttl_days * 86_400_000),
        )

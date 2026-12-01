"""In-memory GraphStore.

Same semantics as the Neo4j store (idempotent upserts, prev_seen, TTL, orphan cleanup) with no
Docker needed. Used by the unit tests, the no-Docker dev API (`make api-dev`) and as a quick
smoke profile. NOT for the numbers you report: those must come from the Neo4j backend.
"""
from __future__ import annotations

import threading
from collections import defaultdict
from typing import Iterable, Optional

from .config import Settings
from .models import TxnEvent, uid
from .store_base import GraphStore


class MemoryGraphStore(GraphStore):
    backend = "memory"

    def __init__(self, settings: Optional[Settings] = None):
        super().__init__(settings)
        self._lock = threading.RLock()
        self._init_state()

    def _init_state(self) -> None:
        self._nodes: dict[str, dict] = {}  # uid -> {"type","props"}
        self._edges: dict[str, dict] = {}  # eid -> {"id","source","target","type","props"}
        self._adj: dict[str, set[str]] = defaultdict(set)
        self._wm = 0

    def ping(self) -> bool:
        return True

    def clear(self) -> None:
        with self._lock:
            self._init_state()

    # ---- writes -------------------------------------------------------------------------
    def upsert_many(self, events: Iterable[TxnEvent]) -> int:
        new = 0
        with self._lock:
            for ev in events:
                if self._upsert_one(ev):
                    new += 1
        return new

    def _upsert_one(self, ev: TxnEvent) -> bool:
        teid = f"T:{ev.txn_id}"
        if teid in self._edges:
            return False  # duplicate delivery: no-op, counters stay correct
        ts = ev.ts_ms
        s_uid, r_uid = uid("Account", ev.sender), uid("Account", ev.receiver)

        self._touch_account(s_uid, ev.sender, ts, "out", ev.amount)
        self._touch_account(r_uid, ev.receiver, ts, "in", ev.amount)

        d_uid = uid("Device", ev.device_id)
        i_uid = uid("IP", ev.ip)
        self._touch_entity(d_uid, "Device", "device_id", ev.device_id, ts)
        self._touch_entity(i_uid, "IP", "ip", ev.ip, ts)
        self._login_edge(s_uid, d_uid, ts, ev.geo)
        self._login_edge(s_uid, i_uid, ts, ev.geo)

        for acct_uid, upi in ((s_uid, ev.sender_upi), (r_uid, ev.receiver_upi)):
            if upi:
                u_uid = uid("UPI", upi)
                self._touch_entity(u_uid, "UPI", "upi_id", upi, ts)
                self._put_edge(f"H:{acct_uid}|{u_uid}", acct_uid, u_uid, "HAS_UPI", {"ts": ts}, merge_ts=True)

        props = {
            "txn_id": ev.txn_id,
            "amount": ev.amount,
            "ts": ts,
            "device_id": ev.device_id,
            "ip": ev.ip,
            "geo": ev.geo,
        }
        self._put_edge(teid, s_uid, r_uid, "TRANSACTED", props)
        self._wm = max(self._wm, ts)
        return True

    def _touch_account(self, u: str, key: str, ts: int, direction: str, amount: float) -> None:
        node = self._nodes.get(u)
        if node is None:
            node = {
                "type": "Account",
                "props": {
                    "account_id": key,
                    "first_seen": ts,
                    "last_seen": ts,
                    "in_count": 0,
                    "out_count": 0,
                    "in_amount": 0.0,
                    "out_amount": 0.0,
                },
            }
            self._nodes[u] = node
        else:
            p = node["props"]
            if ts > p["last_seen"]:
                gap = ts - p["last_seen"]
                if gap >= self.settings.dormancy_gap_days * 86_400_000:
                    # Persisted so the gap is not lost when the account's NEXT event overwrites prev_seen.
                    p["wake_gap_ms"] = int(gap)
                    p["wake_ts"] = ts
                p["prev_seen"] = p["last_seen"]
                p["last_seen"] = ts
            p["first_seen"] = min(p["first_seen"], ts)
        p = node["props"]
        p[f"{direction}_count"] += 1
        p[f"{direction}_amount"] = round(p[f"{direction}_amount"] + amount, 2)

    def _touch_entity(self, u: str, ntype: str, key_name: str, key: str, ts: int) -> None:
        node = self._nodes.get(u)
        if node is None:
            self._nodes[u] = {"type": ntype, "props": {key_name: key, "first_seen": ts, "last_seen": ts}}
        else:
            p = node["props"]
            p["last_seen"] = max(p["last_seen"], ts)
            p["first_seen"] = min(p["first_seen"], ts)

    def _login_edge(self, src: str, dst: str, ts: int, geo: Optional[str]) -> None:
        eid = f"L:{src}|{dst}"
        e = self._edges.get(eid)
        if e is None:
            self._put_edge(eid, src, dst, "LOGGED_IN", {"first_ts": ts, "ts": ts, "count": 1, "geo": geo})
        else:
            p = e["props"]
            p["count"] += 1
            p["first_ts"] = min(p["first_ts"], ts)
            if ts >= p["ts"]:
                p["ts"] = ts
                p["geo"] = geo or p.get("geo")

    def _put_edge(self, eid, src, dst, etype, props, merge_ts: bool = False) -> None:
        e = self._edges.get(eid)
        if e is not None:
            if merge_ts:
                e["props"]["ts"] = max(e["props"]["ts"], props["ts"])
            return
        self._edges[eid] = {"id": eid, "source": src, "target": dst, "type": etype, "props": dict(props)}
        self._adj[src].add(eid)
        self._adj[dst].add(eid)

    # ---- reads --------------------------------------------------------------------------
    def watermark(self) -> int:
        return self._wm

    def _expand(self, uids: list[str], since_ms: int, cap: int) -> list[dict]:
        out: list[dict] = []
        with self._lock:
            for u in uids:
                cand = [
                    self._edges[eid]
                    for eid in self._adj.get(u, ())
                    if self._edges[eid]["props"]["ts"] >= since_ms
                ]
                cand.sort(key=lambda e: e["props"]["ts"], reverse=True)
                for e in cand[:cap]:
                    # drop None values: Neo4j does not store null properties, keep both backends identical
                    out.append({**e, "props": {k: v for k, v in e["props"].items() if v is not None}})
        return out

    def _fetch_nodes(self, uids: list[str]) -> dict[str, dict]:
        with self._lock:
            return {
                u: {"type": self._nodes[u]["type"], "props": dict(self._nodes[u]["props"])}
                for u in uids
                if u in self._nodes
            }

    # ---- TTL ----------------------------------------------------------------------------
    def expire(self, now_ms: Optional[int] = None) -> dict:
        with self._lock:
            edge_cut, acct_cut = self._cutoffs(now_ms)
            dead = [eid for eid, e in self._edges.items() if e["props"]["ts"] < edge_cut]
            for eid in dead:
                e = self._edges.pop(eid)
                self._adj[e["source"]].discard(eid)
                self._adj[e["target"]].discard(eid)
            nodes_removed = 0
            for u in list(self._nodes):
                if self._adj.get(u):
                    continue
                n = self._nodes[u]
                # Accounts outlive their edges (so dormancy stays detectable); others go at once.
                if n["type"] == "Account" and n["props"]["last_seen"] >= acct_cut:
                    continue
                del self._nodes[u]
                self._adj.pop(u, None)
                nodes_removed += 1
            return {"edges_removed": len(dead), "nodes_removed": nodes_removed,
                    "edge_cutoff_ms": edge_cut, "account_cutoff_ms": acct_cut}

    def stats(self) -> dict:
        with self._lock:
            # Pre-fill with zeros so the shape matches the Neo4j backend exactly.
            counts: dict[str, int] = {"Account": 0, "Device": 0, "IP": 0, "UPI": 0}
            for n in self._nodes.values():
                counts[n["type"]] += 1
            ecounts: dict[str, int] = {"TRANSACTED": 0, "LOGGED_IN": 0, "HAS_UPI": 0}
            for e in self._edges.values():
                ecounts[e["type"]] += 1
            return {
                "backend": self.backend,
                "nodes": dict(counts),
                "edges": dict(ecounts),
                "watermark_ms": self._wm,
            }

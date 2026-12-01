"""Neo4j GraphStore (Neo4j 5.x, bolt driver).

All entity nodes are `:Entity:<Type>` with a unique `uid`, so every lookup hits one index.
See cypher/schema.cypher and docs/GRAPH_SCHEMA.md.
"""
from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Iterable, Optional

from .config import Settings
from .models import TxnEvent, uid
from .store_base import GraphStore

log = logging.getLogger("m2.neo4j")

SCHEMA_FILE = Path(__file__).resolve().parents[2] / "cypher" / "schema.cypher"

# ---- Cypher ----------------------------------------------------------------------------
Q_TXN_EXISTS = "MATCH ()-[t:TRANSACTED {txn_id: $txn_id}]->() RETURN count(t) AS c"

# Order matters inside the SET: wake_*/prev_seen read the OLD last_seen before last_seen is overwritten.
Q_ACCOUNT = """
MERGE (a:Entity:Account {{uid: $uid}})
  ON CREATE SET a.account_id = $key, a.first_seen = $ts, a.last_seen = $ts,
                a.in_count = 0, a.out_count = 0, a.in_amount = 0.0, a.out_amount = 0.0
  ON MATCH SET  a.wake_gap_ms = CASE WHEN $ts > a.last_seen AND $ts - a.last_seen >= $gap THEN $ts - a.last_seen ELSE a.wake_gap_ms END,
                a.wake_ts    = CASE WHEN $ts > a.last_seen AND $ts - a.last_seen >= $gap THEN $ts ELSE a.wake_ts END,
                a.prev_seen  = CASE WHEN $ts > a.last_seen THEN a.last_seen ELSE a.prev_seen END,
                a.last_seen  = CASE WHEN $ts > a.last_seen THEN $ts ELSE a.last_seen END,
                a.first_seen = CASE WHEN $ts < a.first_seen THEN $ts ELSE a.first_seen END
SET a.{count} = a.{count} + 1,
    a.{amount} = round((a.{amount} + $amount) * 100) / 100.0
"""

Q_ENTITY = """
MERGE (n:Entity:{label} {{uid: $uid}})
  ON CREATE SET n.{keyname} = $key, n.first_seen = $ts, n.last_seen = $ts
  ON MATCH SET  n.last_seen  = CASE WHEN $ts > n.last_seen THEN $ts ELSE n.last_seen END,
                n.first_seen = CASE WHEN $ts < n.first_seen THEN $ts ELSE n.first_seen END
"""

Q_LOGIN = """
MATCH (a:Entity {uid: $src}), (t:Entity {uid: $dst})
MERGE (a)-[l:LOGGED_IN]->(t)
  ON CREATE SET l.first_ts = $ts, l.ts = $ts, l.count = 1, l.geo = $geo
  ON MATCH SET  l.count = l.count + 1,
                l.first_ts = CASE WHEN $ts < l.first_ts THEN $ts ELSE l.first_ts END,
                l.geo = CASE WHEN $ts >= l.ts THEN coalesce($geo, l.geo) ELSE l.geo END,
                l.ts = CASE WHEN $ts > l.ts THEN $ts ELSE l.ts END
"""

Q_HAS_UPI = """
MATCH (a:Entity {uid: $src}), (u:Entity {uid: $dst})
MERGE (a)-[h:HAS_UPI]->(u)
  ON CREATE SET h.ts = $ts
  ON MATCH SET  h.ts = CASE WHEN $ts > h.ts THEN $ts ELSE h.ts END
"""

Q_TXN = """
MATCH (s:Entity {uid: $src}), (r:Entity {uid: $dst})
CREATE (s)-[:TRANSACTED {txn_id: $txn_id, amount: $amount, ts: $ts,
                         device_id: $device_id, ip: $ip, geo: $geo}]->(r)
"""

Q_WATERMARK_SET = """
MERGE (m:Meta {key: 'watermark'})
SET m.value = CASE WHEN m.value IS NULL OR $ts > m.value THEN $ts ELSE m.value END
"""
Q_WATERMARK_GET = "MATCH (m:Meta {key: 'watermark'}) RETURN m.value AS v"

# Per-node cap keeps hub accounts / shared devices from exploding a traversal.
Q_EXPAND = """
UNWIND $uids AS u
MATCH (a:Entity {uid: u})
CALL {
  WITH a
  MATCH (a)-[r]-(b:Entity)
  WHERE r.ts >= $since
  RETURN r
  ORDER BY r.ts DESC
  LIMIT $cap
}
RETURN CASE type(r)
         WHEN 'TRANSACTED' THEN 'T:' + r.txn_id
         WHEN 'LOGGED_IN'  THEN 'L:' + startNode(r).uid + '|' + endNode(r).uid
         ELSE                   'H:' + startNode(r).uid + '|' + endNode(r).uid
       END AS id,
       startNode(r).uid AS source, endNode(r).uid AS target,
       type(r) AS type, properties(r) AS props
"""  # edge ids are stable, readable and identical to the in-memory store (never elementId)

Q_NODES = """
UNWIND $uids AS u
MATCH (n:Entity {uid: u})
RETURN n.uid AS uid, [l IN labels(n) WHERE l <> 'Entity'][0] AS type, properties(n) AS props
"""

Q_DEL_EDGES = """
MATCH ()-[r:TRANSACTED|LOGGED_IN|HAS_UPI]->()
WHERE r.ts < $cutoff
WITH r LIMIT $batch
DELETE r
RETURN count(*) AS n
"""
Q_DEL_ORPHANS = """
MATCH (n:Entity)
WHERE NOT n:Account AND NOT (n)--()
WITH n LIMIT $batch
DELETE n
RETURN count(*) AS n
"""
Q_DEL_ACCOUNTS = """
MATCH (a:Account)
WHERE a.last_seen < $cutoff AND NOT (a)--()
WITH a LIMIT $batch
DELETE a
RETURN count(*) AS n
"""


class Neo4jGraphStore(GraphStore):
    backend = "neo4j"

    def __init__(self, settings: Optional[Settings] = None):
        super().__init__(settings)
        from neo4j import READ_ACCESS, GraphDatabase  # imported lazily so the memory backend needs no driver
        from neo4j.exceptions import AuthError, ClientError

        self._read = READ_ACCESS
        self._AuthError = AuthError
        self._ClientError = ClientError

        s = self.settings
        self._db = s.neo4j_database
        self._driver = GraphDatabase.driver(
            s.neo4j_uri, auth=(s.neo4j_user, s.neo4j_password), max_connection_pool_size=50
        )

    # ---- lifecycle ----------------------------------------------------------------------
    def close(self) -> None:
        self._driver.close()

    def ping(self) -> bool:
        try:
            self._driver.verify_connectivity()
            return True
        except self._AuthError:
            raise  # wrong password: say so immediately instead of "not reachable" after a minute
        except Exception as exc:  # noqa: BLE001
            log.warning("neo4j ping failed: %s", exc)
            return False

    def ensure_schema(self, retries: int = 30, delay: float = 2.0) -> None:
        for attempt in range(retries):
            if self.ping():
                break
            log.info("waiting for Neo4j (%d/%d)...", attempt + 1, retries)
            time.sleep(delay)
        else:
            raise RuntimeError("Neo4j is not reachable")
        text = SCHEMA_FILE.read_text(encoding="utf-8")
        body = "\n".join(ln for ln in text.splitlines() if not ln.strip().startswith("//"))
        statements = [st.strip() for st in body.split(";") if st.strip()]
        with self._driver.session(database=self._db) as session:
            for st in statements:
                session.run(st).consume()
        log.info("applied %d schema statements", len(statements))

    def clear(self) -> None:
        with self._driver.session(database=self._db) as session:
            while True:
                n = session.run("MATCH (n) WITH n LIMIT 10000 DETACH DELETE n RETURN count(*) AS n").single()["n"]
                if n == 0:
                    break

    # ---- writes -------------------------------------------------------------------------
    def upsert_many(self, events: Iterable[TxnEvent]) -> int:
        evs = list(events)
        if not evs:
            return 0
        with self._driver.session(database=self._db) as session:
            gap = int(self.settings.dormancy_gap_days * 86_400_000)
            return session.execute_write(self._write_batch, evs, gap)

    @staticmethod
    def _write_batch(tx, evs: list[TxnEvent], gap: int) -> int:
        new = 0
        max_ts = 0
        for ev in evs:
            if tx.run(Q_TXN_EXISTS, txn_id=ev.txn_id).single()["c"]:
                continue  # duplicate delivery
            ts = ev.ts_ms
            s_uid, r_uid = uid("Account", ev.sender), uid("Account", ev.receiver)
            d_uid, i_uid = uid("Device", ev.device_id), uid("IP", ev.ip)

            tx.run(Q_ACCOUNT.format(count="out_count", amount="out_amount"),
                   uid=s_uid, key=ev.sender, ts=ts, amount=ev.amount, gap=gap)
            tx.run(Q_ACCOUNT.format(count="in_count", amount="in_amount"),
                   uid=r_uid, key=ev.receiver, ts=ts, amount=ev.amount, gap=gap)
            tx.run(Q_ENTITY.format(label="Device", keyname="device_id"), uid=d_uid, key=ev.device_id, ts=ts)
            tx.run(Q_ENTITY.format(label="IP", keyname="ip"), uid=i_uid, key=ev.ip, ts=ts)
            tx.run(Q_LOGIN, src=s_uid, dst=d_uid, ts=ts, geo=ev.geo)
            tx.run(Q_LOGIN, src=s_uid, dst=i_uid, ts=ts, geo=ev.geo)

            for acct_uid, upi in ((s_uid, ev.sender_upi), (r_uid, ev.receiver_upi)):
                if upi:
                    u_uid = uid("UPI", upi)
                    tx.run(Q_ENTITY.format(label="UPI", keyname="upi_id"), uid=u_uid, key=upi, ts=ts)
                    tx.run(Q_HAS_UPI, src=acct_uid, dst=u_uid, ts=ts)

            tx.run(Q_TXN, src=s_uid, dst=r_uid, txn_id=ev.txn_id, amount=ev.amount, ts=ts,
                   device_id=ev.device_id, ip=ev.ip, geo=ev.geo)
            new += 1
            max_ts = max(max_ts, ts)
        if max_ts:
            tx.run(Q_WATERMARK_SET, ts=max_ts)
        return new

    # ---- reads --------------------------------------------------------------------------
    def watermark(self) -> int:
        with self._driver.session(database=self._db, default_access_mode=self._read) as session:
            rec = session.run(Q_WATERMARK_GET).single()
            return int(rec["v"]) if rec and rec["v"] is not None else 0

    def _expand(self, uids: list[str], since_ms: int, cap: int) -> list[dict]:
        with self._driver.session(database=self._db, default_access_mode=self._read) as session:
            res = session.run(Q_EXPAND, uids=uids, since=since_ms, cap=cap)
            return [dict(r) for r in res]

    def _fetch_nodes(self, uids: list[str]) -> dict[str, dict]:
        with self._driver.session(database=self._db, default_access_mode=self._read) as session:
            res = session.run(Q_NODES, uids=uids)
            out = {}
            for r in res:
                props = dict(r["props"])
                props.pop("uid", None)  # internal key; the in-memory store does not expose it either
                out[r["uid"]] = {"type": r["type"], "props": props}
            return out

    # ---- TTL ----------------------------------------------------------------------------
    def expire(self, now_ms: Optional[int] = None, batch: int = 5000) -> dict:
        edge_cut, acct_cut = self._cutoffs(now_ms)
        totals = {"edges_removed": 0, "nodes_removed": 0}
        with self._driver.session(database=self._db) as session:
            for query, cutoff, key in (
                (Q_DEL_EDGES, edge_cut, "edges_removed"),
                (Q_DEL_ORPHANS, None, "nodes_removed"),
                (Q_DEL_ACCOUNTS, acct_cut, "nodes_removed"),
            ):
                while True:
                    params = {"batch": batch}
                    if cutoff is not None:
                        params["cutoff"] = cutoff
                    try:
                        # execute_write retries transient errors (deadlocks/lock timeouts vs. live ingest)
                        n = session.execute_write(lambda tx, q=query, p=params: tx.run(q, **p).single()["n"])
                    except self._ClientError as exc:
                        # a concurrent write attached an edge to a node we were deleting; the next TTL pass gets it
                        log.warning("expire batch skipped (concurrent write): %s", exc)
                        break
                    totals[key] += n
                    if n < batch:
                        break
        totals["edge_cutoff_ms"] = edge_cut
        totals["account_cutoff_ms"] = acct_cut
        return totals

    def stats(self) -> dict:
        out: dict = {"backend": self.backend, "nodes": {}, "edges": {}}
        with self._driver.session(database=self._db, default_access_mode=self._read) as session:
            for label in ("Account", "Device", "IP", "UPI"):
                out["nodes"][label] = session.run(f"MATCH (n:{label}) RETURN count(n) AS c").single()["c"]
            for rel in ("TRANSACTED", "LOGGED_IN", "HAS_UPI"):
                out["edges"][rel] = session.run(f"MATCH ()-[r:{rel}]->() RETURN count(r) AS c").single()["c"]
        out["watermark_ms"] = self.watermark()
        return out

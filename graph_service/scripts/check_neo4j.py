#!/usr/bin/env python3
"""Day-1 diagnostic for the Neo4j backend. Run it right after `make up`:

    python scripts/check_neo4j.py

Step 1  EXPLAINs every Cypher statement (syntax + semantic check, no data needed)
Step 2  applies the schema and writes/reads/expires a tiny graph, printing PASS/FAIL per step

If something fails you see exactly which statement and the database's own error message,
instead of a stack trace from deep inside the consumer. Exit code 0 = everything passed.
"""
import os
import sys
import traceback
from dataclasses import replace

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from m2 import neo4j_store as ns  # noqa: E402
from m2.config import Settings  # noqa: E402
from m2.models import TxnEvent  # noqa: E402

failed: list[str] = []


def step(name: str, fn) -> None:
    try:
        fn()
        print(f"PASS  {name}")
    except Exception as exc:  # noqa: BLE001
        failed.append(name)
        print(f"FAIL  {name}\n      {type(exc).__name__}: {str(exc)[:400]}")
        if os.environ.get("DEBUG"):
            traceback.print_exc()


def main() -> int:
    cfg = Settings.from_env()
    if cfg.backend != "neo4j":
        cfg = replace(cfg, backend="neo4j")
    try:
        store = ns.Neo4jGraphStore(cfg)
    except ModuleNotFoundError:
        print("The `neo4j` Python driver is missing: pip install -r requirements.txt")
        return 2
    try:
        reachable = store.ping()
    except Exception as exc:  # noqa: BLE001 - AuthError
        print(f"Neo4j rejected the login ({type(exc).__name__}): check NEO4J_USER / NEO4J_PASSWORD.\n"
              "Note: the password is fixed when the data volume is first created; after changing it run `make reset`.")
        return 2
    if not reachable:
        print(f"Cannot reach Neo4j at {cfg.neo4j_uri} (user {cfg.neo4j_user}). Is `make up` finished?")
        return 2
    print(f"connected to {cfg.neo4j_uri}")

    store.ensure_schema()

    # ---- step 1: EXPLAIN every query -----------------------------------------------------
    params = dict(uid="A:x", key="x", ts=1, amount=1.0, gap=1, src="A:x", dst="A:y", geo=None,
                  txn_id="t", device_id="d", ip="10.0.0.1", uids=["A:x"], since=0, cap=5,
                  cutoff=0, batch=10)
    queries = {
        "TXN_EXISTS": ns.Q_TXN_EXISTS,
        "ACCOUNT(out)": ns.Q_ACCOUNT.format(count="out_count", amount="out_amount"),
        "ACCOUNT(in)": ns.Q_ACCOUNT.format(count="in_count", amount="in_amount"),
        "ENTITY": ns.Q_ENTITY.format(label="Device", keyname="device_id"),
        "LOGIN": ns.Q_LOGIN, "HAS_UPI": ns.Q_HAS_UPI, "TXN": ns.Q_TXN,
        "WATERMARK_SET": ns.Q_WATERMARK_SET, "WATERMARK_GET": ns.Q_WATERMARK_GET,
        "EXPAND": ns.Q_EXPAND, "NODES": ns.Q_NODES,
        "DEL_EDGES": ns.Q_DEL_EDGES, "DEL_ORPHANS": ns.Q_DEL_ORPHANS, "DEL_ACCOUNTS": ns.Q_DEL_ACCOUNTS,
    }

    def explain(q: str):
        def run():
            with store._driver.session(database=store._db) as s:  # noqa: SLF001
                s.run("EXPLAIN " + q, **params).consume()
        return run

    for name, q in queries.items():
        step(f"EXPLAIN {name}", explain(q))

    # ---- step 2: behaviour on a throw-away graph ------------------------------------------
    ts = 1_800_000_000_000
    day = 86_400_000

    def ev(txn, s, r, t, dev, ip):
        return TxnEvent(txn_id=txn, sender=s, receiver=r, amount=10.0, timestamp=t, device_id=dev, ip=ip)

    def write():
        store.clear()
        n = store.upsert_many([ev("chk1", "chk_a", "chk_b", ts, "chk_dev", "10.9.0.1"),
                               ev("chk2", "chk_c", "chk_a", ts + 1000, "chk_dev", "10.9.0.2")])
        assert n == 2, f"expected 2 new transactions, got {n}"
        assert store.upsert_many([ev("chk1", "chk_a", "chk_b", ts, "chk_dev", "10.9.0.1")]) == 0, "duplicate not ignored"

    def read():
        sg = store.get_subgraph("chk_a", "chk_b", hops=2)
        ids = {n["id"] for n in sg["nodes"]}
        assert "A:chk_c" in ids and "D:chk_dev" in ids, f"nodes: {sorted(ids)}"
        eids = {e["id"] for e in sg["edges"]}
        assert {"T:chk1", "T:chk2"} <= eids, f"edge ids: {sorted(eids)}"
        a = store.get_account("chk_a")["props"]
        assert a["out_count"] == 1 and a["in_count"] == 1, a

    def wake():
        store.upsert_many([ev("chk3", "chk_b", "chk_a", ts + 40 * day, "chk_dev2", "10.9.0.3")])
        p = store.get_account("chk_a")["props"]
        assert p.get("wake_gap_ms", 0) >= 39 * day, p

    def expire():
        r = store.expire()
        assert r["edges_removed"] >= 1 and store.get_account("chk_a") is not None, r

    def clean():
        store.clear()
        assert sum(store.stats()["nodes"].values()) == 0

    for name, fn in (("write + duplicate", write), ("get_subgraph", read), ("dormancy facts", wake),
                     ("expire keeps accounts", expire), ("clear", clean)):
        step(name, fn)

    store.close()
    print("\nRESULT:", "ALL CHECKS PASSED" if not failed else f"{len(failed)} FAILED: {failed}")
    print("Next: M2_TEST_NEO4J=1 pytest   (the full contract suite on Neo4j)")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())

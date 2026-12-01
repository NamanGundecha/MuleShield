#!/usr/bin/env python3
"""End-to-end check of the REAL stack (Kafka -> consumer -> Neo4j -> API). Run it after:

    docker compose --profile app up -d --build
    python scripts/smoke_test.py

It (1) pushes data/sample_events.jsonl plus one malformed message into Kafka, (2) waits for the
graph to fill, (3) asserts that every detection pattern is visible through the API, and
(4) checks the malformed message arrived on the dead-letter topic.

Uses only the standard library for HTTP; needs `confluent-kafka` (pip install -r requirements.txt).
Exit code 0 = all checks passed.
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from m2.config import Settings  # noqa: E402

DAY_MS = 86_400_000
failures: list[str] = []


def get(base: str, path: str, **params):
    url = base + path + ("?" + urllib.parse.urlencode(params) if params else "")
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def check(name: str, ok: bool, detail: str = "") -> None:
    print(("PASS  " if ok else "FAIL  ") + name + (f"   [{detail}]" if detail and not ok else ""))
    if not ok:
        failures.append(name)


def main() -> int:
    cfg = Settings.from_env()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--bootstrap", default=cfg.kafka_bootstrap)
    ap.add_argument("--topic", default=cfg.kafka_topic)
    ap.add_argument("--dlq", default=cfg.kafka_dlq_topic)
    ap.add_argument("--file", default="data/sample_events.jsonl")
    ap.add_argument("--timeout", type=int, default=90)
    a = ap.parse_args()

    try:
        h = get(a.api, "/health")
    except (urllib.error.URLError, OSError) as exc:
        print(f"API not reachable at {a.api}: {exc}\nStart the stack: docker compose --profile app up -d --build")
        return 2
    check("API healthy", h.get("status") == "ok", str(h))
    print(f"backend = {h.get('backend')}")

    # Subscribe to the DLQ BEFORE producing so the malformed message cannot be missed.
    from confluent_kafka import Consumer

    from m2.kafka_producer import produce_file

    dlq = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"smoke-{int(time.time())}",
                    "auto.offset.reset": "earliest", "enable.auto.commit": False})  # we match our own unique id
    dlq.subscribe([a.dlq])
    dlq.poll(3.0)  # join the group / get partitions assigned

    from confluent_kafka import Producer
    prod = Producer({"bootstrap.servers": a.bootstrap})
    bad_id = f"smoke_bad_{int(time.time())}"
    prod.produce(a.topic, key="smoke", value=json.dumps({"txn_id": bad_id, "amount": -5}).encode())
    prod.flush(10)
    print("produce:", produce_file(a.file, a.bootstrap, a.topic))

    # Wait until the last sample transaction is visible.
    deadline = time.time() + a.timeout
    while time.time() < deadline:
        try:
            if get(a.api, "/stats")["edges"]["TRANSACTED"] >= 104:
                break
        except (urllib.error.URLError, OSError, KeyError):
            pass
        time.sleep(1)
    st = get(a.api, "/stats")
    # 105 sent; the TTL worker may already have expired the one 60-day-old edge (dorm_01's first payment).
    check("sample transactions ingested (>= 104 of 105)", st["edges"]["TRANSACTED"] >= 104, str(st))

    def sg(s, r, hops, **kw):
        return get(a.api, "/subgraph", sender=s, receiver=r, hops=hops, **kw)

    def accounts(g):
        return {n["key"] for n in g["nodes"] if n["type"] == "Account"}

    g = sg("victim_01", "mule_01", 1)
    check("fan-out: victim reaches all 10 mules in 1 hop",
          {f"mule_{i:02d}" for i in range(1, 11)} <= accounts(g), str(sorted(accounts(g))))
    check("fan-out: cash-out account visible at 2 hops", "cashout_01" in accounts(sg("victim_01", "mule_01", 2)))

    g = sg("mule_01", "cashout_01", 1)
    users = {e["source"] for e in g["edges"] if e["type"] == "LOGGED_IN" and e["target"] == "D:dev_emu_01"}
    check("shared device: 4 mule accounts use dev_emu_01", len(users) == 4, str(users))

    g = sg("mule_hub_01", "cashout_01", 1)
    senders = {e["source"] for e in g["edges"] if e["type"] == "TRANSACTED" and e["target"] == "A:mule_hub_01"}
    check("fan-in: collector has 8 distinct senders", len(senders) == 8, str(len(senders)))

    g = sg("cyc_a", "cyc_b", 2)
    pairs = {(e["source"], e["target"]) for e in g["edges"] if e["type"] == "TRANSACTED"}
    check("circular flow: cyc_a->cyc_b->cyc_c->cyc_a all present",
          {("A:cyc_a", "A:cyc_b"), ("A:cyc_b", "A:cyc_c"), ("A:cyc_c", "A:cyc_a")} <= pairs)

    dorm = get(a.api, "/accounts/dorm_01")
    check("dormancy: dorm_01 woke up after ~60 days", dorm.get("wake_gap_ms", 0) >= 59 * DAY_MS, str(dorm))

    g = sg("victim_01", "mule_01", 3, window_minutes=60)
    check("contract: meta present, latency reported", g["meta"]["latency_ms"] >= 0 and g["meta"]["backend"] == h["backend"])
    print(f"      3-hop windowed query: {g['meta']['node_count']} nodes, {g['meta']['latency_ms']} ms (server side)")

    # Dead letter: wait for our malformed message to show up.
    found, deadline = False, time.time() + 30
    while time.time() < deadline and not found:
        m = dlq.poll(1.0)
        if m is not None and not m.error() and bad_id.encode() in (m.value() or b""):
            found = True
    dlq.close()
    check("dead-letter: malformed message arrived on the DLQ topic", found)

    print("\nRESULT:", "ALL CHECKS PASSED" if not failures else f"{len(failures)} FAILED: {failures}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())

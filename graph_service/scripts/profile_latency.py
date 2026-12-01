#!/usr/bin/env python3
"""Latency profile for M2's deliverable ("latency profile").

Measures, on the chosen backend:
  1. ingestion   validate + upsert, per batch and amortised per event (no Kafka in this number)
  2. get_subgraph  p50 / p95 / p99 for hops 1, 2, 3, with and without a time window
  3. hub stress  get_subgraph on accounts that share one device with ~N other accounts

EVIDENCE RULE (project brief): only report numbers you measured. The in-memory backend is a
smoke test, not the number to publish; publish the output of `--backend neo4j`.

    python scripts/profile_latency.py --backend memory --events 20000 --queries 500
    python scripts/profile_latency.py --backend neo4j  --events 50000 --queries 1000 --clear

Data: synthetic and generated here (accounts prof_acc_*), unless --file points at M1's dataset.
Writes results/latency_<backend>_<UTC time>.json and .md
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import random
import statistics
import sys
import time
from dataclasses import replace
from datetime import datetime, timezone

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(ROOT, "src"))

from m2.config import Settings  # noqa: E402
from m2.factory import create_store  # noqa: E402
from m2.pipeline import IngestPipeline, read_events_file  # noqa: E402

DAY_MS = 86_400_000


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return float("nan")
    k = max(0, min(len(sorted_vals) - 1, int(round(p / 100.0 * len(sorted_vals) + 0.5)) - 1))
    return sorted_vals[k]


def summarize(vals: list[float]) -> dict:
    s = sorted(vals)
    return {
        "n": len(s),
        "mean_ms": round(statistics.fmean(s), 3) if s else None,
        "p50_ms": round(pct(s, 50), 3),
        "p95_ms": round(pct(s, 95), 3),
        "p99_ms": round(pct(s, 99), 3),
        "max_ms": round(s[-1], 3) if s else None,
    }


def synth_events(n: int, seed: int, hub_size: int, events_per_account: float = 4.0) -> tuple[list[dict], list[str]]:
    """n events spread over 23 hours + a hub device shared by `hub_size` accounts.

    events_per_account sets graph density: ~4 means each account makes/receives about 4 payments a
    day (sparse, like real retail payments). Use a large value (e.g. 40) for a dense stress test.
    """
    rng = random.Random(seed)
    n_acc = max(hub_size + 300, int(n / events_per_account))
    accts = [f"prof_acc_{i:06d}" for i in range(n_acc)]
    dev = {a: f"prof_dev_{i:06d}" for i, a in enumerate(accts)}
    ip = {a: f"10.{(i // 65000) % 250}.{(i // 250) % 250}.{i % 250 + 1}" for i, a in enumerate(accts)}
    # a few devices shared by small groups (family phones) and one big hub (mule farm)
    for i in range(0, n_acc - 3, 25):
        for j in range(1, 3):
            dev[accts[i + j]] = dev[accts[i]]
    hub_members = accts[:hub_size]
    for a in hub_members:
        dev[a] = "prof_dev_hub"
        ip[a] = "10.250.250.1"
    t0 = int(datetime(2026, 11, 1, tzinfo=timezone.utc).timestamp() * 1000)
    step = (23 * 3_600_000) / max(n, 1)
    events = []
    for i in range(n):
        a = accts[int(rng.paretovariate(1.2)) % n_acc] if rng.random() < 0.3 else rng.choice(accts)
        b = rng.choice(accts)
        while b == a:
            b = rng.choice(accts)
        events.append({
            "txn_id": f"prof_tx_{i:08d}", "sender": a, "receiver": b,
            "amount": round(rng.uniform(20, 5000), 2), "device_id": dev[a], "ip": ip[a],
            "geo": "Mumbai", "timestamp": int(t0 + i * step),
        })
    return events, hub_members


def timed_queries(store, pairs, hops, window):
    out, trunc, nodes, edges = [], 0, [], []
    for s, r in pairs:
        t = time.perf_counter()
        sg = store.get_subgraph(s, r, hops=hops, window_minutes=window)
        out.append((time.perf_counter() - t) * 1000)
        trunc += bool(sg["meta"]["truncated"])
        nodes.append(sg["meta"]["node_count"])
        edges.append(sg["meta"]["edge_count"])
    return out, trunc, statistics.fmean(nodes), statistics.fmean(edges)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--backend", choices=["memory", "neo4j"], default="memory")
    ap.add_argument("--events", type=int, default=20000)
    ap.add_argument("--queries", type=int, default=500, help="queries per (hops, window) setting")
    ap.add_argument("--batch-size", type=int, default=200)
    ap.add_argument("--events-per-account", type=float, default=4.0,
                    help="graph density; 4 = sparse/realistic, 40 = dense stress test")
    ap.add_argument("--hub-size", type=int, default=150, help="accounts sharing the hub device")
    ap.add_argument("--file", help="profile on M1's dataset instead of synthetic events")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--clear", action="store_true", help="DELETE ALL DATA in the graph first (be careful)")
    ap.add_argument("--budget-ms", type=float, default=20.0,
                    help="p95 budget for 3-hop get_subgraph. 20 ms is M2's PROPOSAL, not a brief requirement")
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "results"))
    a = ap.parse_args()

    cfg = replace(Settings.from_env(), backend=a.backend)
    store = create_store(cfg)
    store.ensure_schema()
    if a.clear:
        store.clear()

    if a.file:
        events, hub_members = list(read_events_file(a.file)), []
        data_desc = f"file {a.file}"
    else:
        events, hub_members = synth_events(a.events, a.seed, a.hub_size, a.events_per_account)
        data_desc = f"synthetic ({a.events} events, ~{a.events_per_account:g} events/account, seed {a.seed})"
    print(f"backend={a.backend} data={data_desc}")

    # ---- 1. ingestion --------------------------------------------------------------------
    pipe = IngestPipeline(store)
    batch_ms, per_event_ms, ok = [], [], 0
    t_all = time.perf_counter()
    for i in range(0, len(events), a.batch_size):
        chunk = events[i:i + a.batch_size]
        t = time.perf_counter()
        res = pipe.process(chunk)
        dt = (time.perf_counter() - t) * 1000
        batch_ms.append(dt)
        per_event_ms.append(dt / len(chunk))
        ok += res.inserted
    total_s = time.perf_counter() - t_all
    ingest = {
        "events": len(events), "inserted": ok, "batch_size": a.batch_size,
        "throughput_events_per_s": round(len(events) / total_s, 1),
        "batch": summarize(batch_ms), "amortised_per_event": summarize(per_event_ms),
    }
    print(f"ingest: {ingest['throughput_events_per_s']} events/s, "
          f"amortised p95 {ingest['amortised_per_event']['p95_ms']} ms/event")

    # ---- 2. get_subgraph -----------------------------------------------------------------
    rng = random.Random(a.seed + 1)
    tail = events[int(len(events) * 0.9):] or events
    pairs = [(e["sender"], e["receiver"]) for e in (rng.choice(tail) for _ in range(a.queries))]
    for s, r in pairs[:20]:  # warm-up (driver pool, page cache); not recorded
        store.get_subgraph(s, r, hops=3)

    queries = {}
    for hops in (1, 2, 3):
        for window in (None, 60.0):
            lat, trunc, avg_n, avg_e = timed_queries(store, pairs, hops, window)
            key = f"hops={hops},window={'all' if window is None else str(int(window)) + 'min'}"
            queries[key] = {**summarize(lat), "truncated_pct": round(100 * trunc / len(pairs), 1),
                            "avg_nodes": round(avg_n, 1), "avg_edges": round(avg_e, 1)}
            print(f"{key:<24} p50 {queries[key]['p50_ms']:>8} ms  p95 {queries[key]['p95_ms']:>8} ms")

    # ---- 3. hub stress -------------------------------------------------------------------
    hub = None
    if hub_members:
        hub_pairs = [(a1, a2) for a1, a2 in zip(hub_members[:50], hub_members[50:100])] or [(hub_members[0], hub_members[1])]
        lat, trunc, avg_n, avg_e = timed_queries(store, hub_pairs, 3, None)
        hub = {**summarize(lat), "truncated_pct": round(100 * trunc / len(hub_pairs), 1),
               "avg_nodes": round(avg_n, 1), "avg_edges": round(avg_e, 1),
               "note": f"accounts sharing one device with {len(hub_members)} accounts"}
        print(f"hub stress               p50 {hub['p50_ms']:>8} ms  p95 {hub['p95_ms']:>8} ms")

    p95_3 = queries["hops=3,window=all"]["p95_ms"]
    result = {
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "backend": a.backend, "data": data_desc,
        "environment": {"python": platform.python_version(), "platform": platform.platform(),
                        "cpus": os.cpu_count()},
        "graph": store.stats(),
        "ingest": ingest, "get_subgraph": queries, "hub_stress": hub,
        "budget": {"metric": "p95 get_subgraph hops=3 window=all", "budget_ms": a.budget_ms,
                   "measured_ms": p95_3, "within_budget": p95_3 <= a.budget_ms,
                   "note": "budget is M2's proposal; agree it with M4/M5 (M4's model has its own 50 ms target)"},
        "caveats": (["IN-MEMORY BACKEND: smoke-test numbers only. Do not report them as database performance."]
                    if a.backend == "memory" else
                    ["Single local Neo4j container, no Kafka in the ingestion numbers, synthetic data."]),
    }

    os.makedirs(a.out_dir, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    base = os.path.join(a.out_dir, f"latency_{a.backend}_{stamp}")
    with open(base + ".json", "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2, default=str)
    with open(base + ".md", "w", encoding="utf-8") as fh:
        fh.write(render_md(result))
    print("wrote", base + ".json /.md")
    store.close()
    return 0


def render_md(r: dict) -> str:
    L = [f"# M2 latency profile ({r['backend']})", "",
         f"- generated: {r['generated_utc']}", f"- data: {r['data']}",
         f"- environment: Python {r['environment']['python']}, {r['environment']['cpus']} CPUs, "
         f"{r['environment']['platform']}",
         f"- graph: {r['graph']['nodes']} nodes, {r['graph']['edges']} edges", ""]
    for c in r["caveats"]:
        L.append(f"> **Caveat:** {c}")
    L += ["", "## Ingestion (validate + upsert, no Kafka)", "",
          f"Throughput: **{r['ingest']['throughput_events_per_s']} events/s** (batch size {r['ingest']['batch_size']})", "",
          "| measure | n | mean ms | p50 ms | p95 ms | p99 ms | max ms |", "|---|---|---|---|---|---|---|"]
    for name, k in (("per batch", "batch"), ("amortised per event", "amortised_per_event")):
        s = r["ingest"][k]
        L.append(f"| {name} | {s['n']} | {s['mean_ms']} | {s['p50_ms']} | {s['p95_ms']} | {s['p99_ms']} | {s['max_ms']} |")
    L += ["", "## get_subgraph", "",
          "| setting | n | mean ms | p50 ms | p95 ms | p99 ms | max ms | avg nodes | avg edges | truncated % |", "|---|---|---|---|---|---|---|---|---|---|"]
    for k, s in r["get_subgraph"].items():
        L.append(f"| {k} | {s['n']} | {s['mean_ms']} | {s['p50_ms']} | {s['p95_ms']} | {s['p99_ms']} | {s['max_ms']} | {s['avg_nodes']} | {s['avg_edges']} | {s['truncated_pct']} |")
    if r["hub_stress"]:
        h = r["hub_stress"]
        L += ["", f"Hub stress ({h['note']}): p50 {h['p50_ms']} ms, p95 {h['p95_ms']} ms, "
                  f"p99 {h['p99_ms']} ms, avg {h['avg_nodes']} nodes, truncated {h['truncated_pct']}%"]
    b = r["budget"]
    L += ["", "## Budget check", "",
          f"{b['metric']}: measured **{b['measured_ms']} ms** vs proposed budget {b['budget_ms']} ms -> "
          f"**{'within' if b['within_budget'] else 'OVER'} budget**.", "", f"_{b['note']}_", ""]
    return "\n".join(L)


if __name__ == "__main__":
    sys.exit(main())

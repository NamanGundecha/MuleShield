#!/usr/bin/env python3
"""Generate data/sample_events.jsonl: a small, hand-designed event file for M2's own testing.

This is NOT M1's dataset. It exists so M2 can build and test the consumer/graph/API on day 1
without waiting for M1, and it contains one clear example of every pattern the graph must
make visible to M3/M4:

  * normal P2P transfers                      (u_01 .. u_12)
  * a legitimate kirana merchant              (kirana_01, many small inbound payments)
  * RS 4,999 fan-out to 10 mule accounts      (victim_01 -> mule_01 .. mule_10 -> cashout_01)
  * shared-device / shared-IP mule cluster    (mule_01..04 share dev_emu_01; mule_05..07 share dev_emu_02)
  * fan-in to a collector account             (victim_02..09 -> mule_hub_01 -> cashout_01)
  * circular flow                             (cyc_a -> cyc_b -> cyc_c -> cyc_a)
  * dormant account waking up                 (dorm_01: quiet for 60 days, then 95,000 in / 94,000 out)

Output is deterministic (fixed seed). A few events carry a `label` field on purpose: the graph
must ignore it (labels must never enter the graph).
"""
from __future__ import annotations

import json
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "sample_events.jsonl"
T0 = datetime(2026, 11, 1, 10, 0, 0, tzinfo=timezone.utc)

rng = random.Random(7)
events: list[dict] = []


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def add(when: datetime, sender: str, receiver: str, amount: float, device: str, ip: str,
        geo: str = "Mumbai", label: str | None = None, **extra) -> None:
    ev = {
        "sender": sender,
        "receiver": receiver,
        "amount": amount,
        "device_id": device,
        "ip": ip,
        "geo": geo,
        "timestamp": iso(when),
        **extra,
    }
    if label:
        ev["label"] = label
    events.append(ev)


def user_ip(n: int) -> str:
    return f"49.36.{n // 250}.{n % 250 + 1}"


# --- A. normal P2P: 12 users, 30 transfers over 6 hours ----------------------------------
for i in range(30):
    a, b = rng.sample(range(1, 13), 2)
    add(T0 + timedelta(minutes=rng.randint(0, 360), seconds=rng.randint(0, 59)),
        f"u_{a:02d}", f"u_{b:02d}", float(rng.choice([50, 120, 300, 750, 1500, 3000])),
        f"dev_u_{a:02d}", user_ip(a), geo=rng.choice(["Mumbai", "Pune", "Delhi"]), label="legit")

# --- B. legitimate kirana merchant: 15 customers, 40 small payments ----------------------
for i in range(40):
    c = rng.randint(1, 15)
    add(T0 + timedelta(minutes=rng.randint(0, 420), seconds=rng.randint(0, 59)),
        f"cust_{c:02d}", "kirana_01", float(rng.choice([20, 45, 80, 150, 300, 480])),
        f"dev_cust_{c:02d}", user_ip(100 + c), geo="Nagpur", label="legit",
        receiver_upi="kirana01@upi")

# --- C. Rs 4,999 fan-out, mule cluster with shared devices -------------------------------
t_c = T0 + timedelta(hours=7)
for i in range(1, 11):  # victim pays 10 mules within ~30 s
    add(t_c + timedelta(seconds=3 * (i - 1)), "victim_01", f"mule_{i:02d}", 4999.0,
        "dev_victim_01", user_ip(200), geo="Nagpur", label="mule",
        receiver_upi=f"mule{i:02d}@upi")
shared_dev = {**{i: "dev_emu_01" for i in range(1, 5)}, **{i: "dev_emu_02" for i in range(5, 8)}}
shared_ip = {**{i: "103.21.5.9" for i in range(1, 5)}, **{i: "103.21.5.10" for i in range(5, 8)}}
for i in range(1, 11):  # each mule forwards to one cash-out account ~20-40 s later
    add(t_c + timedelta(seconds=30 + 2 * i), f"mule_{i:02d}", "cashout_01", 4900.0,
        shared_dev.get(i, f"dev_mule_{i:02d}"), shared_ip.get(i, f"103.21.6.{i}"),
        geo="Kolkata", label="mule")

# --- D. fan-in to a collector account -----------------------------------------------------
t_d = T0 + timedelta(hours=8)
for i in range(2, 10):
    add(t_d + timedelta(seconds=5 * i), f"victim_{i:02d}", "mule_hub_01", 4999.0,
        f"dev_victim_{i:02d}", user_ip(210 + i), geo="Jaipur", label="mule")
add(t_d + timedelta(seconds=75), "mule_hub_01", "cashout_01", 39000.0,
    "dev_hub_01", "103.21.7.1", geo="Kolkata", label="mule")

# --- E. circular flow ---------------------------------------------------------------------
t_e = T0 + timedelta(hours=8, minutes=30)
for k, (a, b, amt) in enumerate([("cyc_a", "cyc_b", 20000.0), ("cyc_b", "cyc_c", 19800.0),
                                  ("cyc_c", "cyc_a", 19600.0)]):
    add(t_e + timedelta(seconds=40 * k), a, b, amt, f"dev_{a}", f"103.21.8.{k + 1}",
        geo="Surat", label="mule")

# --- F. dormant account waking up ---------------------------------------------------------
add(T0 - timedelta(days=60), "dorm_01", "u_01", 500.0, "dev_dorm_01", "49.37.1.1",
    geo="Indore", label="legit")
t_f = T0 + timedelta(hours=9)
add(t_f, "victim_10", "dorm_01", 95000.0, "dev_victim_10", user_ip(230), geo="Indore", label="mule")
add(t_f + timedelta(seconds=60), "dorm_01", "cashout_02", 94000.0, "dev_dorm_01", "49.37.1.1",
    geo="Indore", label="mule")

# --- finish: sort by time, number the transactions, write ----------------------------------
events.sort(key=lambda e: e["timestamp"])
for n, ev in enumerate(events, start=1):
    ev["txn_id"] = f"tx_{n:05d}"
    # put txn_id first for readability
    events[n - 1] = {"txn_id": ev["txn_id"], **{k: v for k, v in ev.items() if k != "txn_id"}}

OUT.parent.mkdir(parents=True, exist_ok=True)
with OUT.open("w", encoding="utf-8") as fh:
    for ev in events:
        fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
print(f"wrote {len(events)} events -> {OUT}", file=sys.stderr)

#!/usr/bin/env python3
"""Check an events file against the frozen event contract. Use it for the Week-1 sync with M1:

    python scripts/validate_events.py path/to/m1_dataset.parquet

Exit code 0 = every row valid, 1 = some rows rejected, 2 = file unreadable.
"""
import argparse
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pydantic import ValidationError  # noqa: E402

from m2.models import TxnEvent  # noqa: E402
from m2.pipeline import read_events_file  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("file")
    ap.add_argument("--show", type=int, default=10, help="how many example errors to print")
    a = ap.parse_args()

    total = ok = 0
    errors: Counter = Counter()
    examples: list[str] = []
    ids: set[str] = set()
    dup = 0
    accounts: set[str] = set()
    devices: set[str] = set()
    ips: set[str] = set()
    ts_min = ts_max = None
    extra_fields: Counter = Counter()
    known = set(TxnEvent.model_fields)

    try:
        for raw in read_events_file(a.file):
            total += 1
            for k in raw:
                if k not in known:
                    extra_fields[k] += 1
            try:
                ev = TxnEvent.model_validate(raw)
            except (ValidationError, ValueError) as exc:
                first = str(exc).splitlines()
                key = " | ".join(first[1:3]).strip() if len(first) > 2 else first[0]
                errors[key[:120]] += 1
                if len(examples) < a.show:
                    examples.append(f"row {total}: {key[:160]}")
                continue
            ok += 1
            if ev.txn_id in ids:
                dup += 1
            ids.add(ev.txn_id)
            accounts.update((ev.sender, ev.receiver))
            devices.add(ev.device_id)
            ips.add(ev.ip)
            ts_min = ev.ts_ms if ts_min is None else min(ts_min, ev.ts_ms)
            ts_max = ev.ts_ms if ts_max is None else max(ts_max, ev.ts_ms)
    except Exception as exc:  # noqa: BLE001
        print(f"cannot read {a.file}: {exc}")
        return 2

    def fmt(ms):
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat() if ms else "-"

    print(f"file          : {a.file}")
    print(f"rows          : {total}  valid: {ok}  rejected: {total - ok}")
    print(f"duplicate ids : {dup}  (duplicates are ignored by the graph, but check M1's generator)")
    print(f"accounts      : {len(accounts)}   devices: {len(devices)}   ips: {len(ips)}")
    print(f"time range    : {fmt(ts_min)} -> {fmt(ts_max)}")
    if extra_fields:
        print(f"extra fields  : {dict(extra_fields)}  (ignored by the graph - labels never enter it)")
    if errors:
        print("\ntop problems:")
        for msg, n in errors.most_common(5):
            print(f"  {n:>7} x {msg}")
        print("\nexamples:")
        for ex in examples:
            print("  " + ex)
        return 1
    print("\nOK: all rows match the contract")
    return 0


if __name__ == "__main__":
    sys.exit(main())

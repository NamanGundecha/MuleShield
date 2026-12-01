#!/usr/bin/env python3
"""Write the frozen JSON Schemas (event in, subgraph out) to schemas/. Re-run after any model change."""
import json
import os
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(ROOT, "src"))

from m2.models import SubgraphResponse, TxnEvent  # noqa: E402

if __name__ == "__main__":
    out = os.path.join(ROOT, "schemas")
    os.makedirs(out, exist_ok=True)
    for name, model in (("txn_event.schema.json", TxnEvent), ("subgraph.schema.json", SubgraphResponse)):
        path = os.path.join(out, name)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(model.model_json_schema(), fh, indent=2)
            fh.write("\n")
        print("wrote", os.path.normpath(path))

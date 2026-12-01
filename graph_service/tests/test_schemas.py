import json
from pathlib import Path

import jsonschema
import pytest

from m2.models import SubgraphResponse, TxnEvent
from conftest import SAMPLE

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"


def test_committed_schemas_are_current():
    """If this fails, run `make schemas` and tell M1/M3/M4/M5 the contract changed."""
    for name, model in (("txn_event.schema.json", TxnEvent), ("subgraph.schema.json", SubgraphResponse)):
        assert json.loads((SCHEMAS / name).read_text()) == model.model_json_schema(), name


def test_sample_events_satisfy_event_schema_after_normalisation():
    schema = json.loads((SCHEMAS / "txn_event.schema.json").read_text())
    for line in open(SAMPLE):
        ev = TxnEvent.model_validate(json.loads(line))
        jsonschema.validate(ev.model_dump(mode="json"), schema)


def test_live_subgraph_satisfies_subgraph_schema(sample_store):
    schema = json.loads((SCHEMAS / "subgraph.schema.json").read_text())
    sg = sample_store.get_subgraph("victim_01", "mule_01", hops=3, window_minutes=120)
    jsonschema.validate(sg, schema)
    SubgraphResponse.model_validate(sg)


def test_event_schema_marks_required_fields():
    req = set(json.loads((SCHEMAS / "txn_event.schema.json").read_text())["required"])
    assert req == {"txn_id", "sender", "receiver", "amount", "device_id", "ip", "timestamp"}

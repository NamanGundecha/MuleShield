"""HTTP layer. Needs fastapi + httpx (pip install -r requirements.txt); skipped otherwise."""
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from conftest import SAMPLE, make_settings  # noqa: E402
from m2.api import create_app  # noqa: E402
from m2.memory_store import MemoryGraphStore  # noqa: E402
from m2.pipeline import IngestPipeline, read_events_file  # noqa: E402


@pytest.fixture
def client():
    st = MemoryGraphStore(make_settings(backend="memory"))
    IngestPipeline(st).process_stream(read_events_file(SAMPLE))
    with TestClient(create_app(store=st)) as c:
        yield c


def test_health_and_stats(client):
    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/stats").json()["edges"]["TRANSACTED"] == 105


def test_subgraph_contract(client):
    r = client.get("/subgraph", params={"sender": "victim_01", "receiver": "mule_01", "hops": 2})
    assert r.status_code == 200
    body = r.json()
    assert body["meta"]["node_count"] == len(body["nodes"]) and body["hops"] == 2
    assert any(n["id"] == "A:cashout_01" for n in body["nodes"])


def test_subgraph_validation_errors(client):
    assert client.get("/subgraph", params={"sender": "a"}).status_code == 422
    assert client.get("/subgraph", params={"sender": "a", "receiver": "b", "hops": 9}).status_code == 422
    assert client.get("/subgraph", params={"sender": "a", "receiver": "b", "window_minutes": 0}).status_code == 422


def test_cytoscape_endpoint(client):
    r = client.get("/subgraph/cytoscape", params={"sender": "cyc_a", "receiver": "cyc_b", "hops": 2})
    els = r.json()["elements"]
    assert els["nodes"] and els["edges"] and "source" in els["edges"][0]["data"]


def test_account_endpoint(client):
    assert client.get("/accounts/dorm_01").json()["wake_gap_ms"] > 0
    assert client.get("/accounts/nobody").status_code == 404


def test_post_events_and_dlq_style_counts(client):
    good = {"txn_id": "api1", "sender": "p", "receiver": "q", "amount": 1, "device_id": "d", "ip": "10.0.0.9",
            "timestamp": "2026-11-02T00:00:00Z"}
    r = client.post("/events", json={"events": [good, {"txn_id": "bad"}]}).json()
    assert r["inserted"] == 1 and r["invalid"] == 1
    assert client.get("/accounts/p").status_code == 200
    assert client.post("/events", json={"events": [good] * 1001}).status_code == 413
    assert client.post("/admin/expire").status_code == 200

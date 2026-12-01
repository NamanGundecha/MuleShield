"""
Tests for the optional Member 2 bridge. They do not need FastAPI.
    cd api && python -m pytest -q test_m2_bridge.py
"""
import importlib
import os

import pytest

import m2_bridge


def load(mode):
    os.environ["MULESHIELD_M2"] = mode
    return importlib.reload(m2_bridge)


def ev(i, s="a@upi", r="b@upi", amt=500, ts="2026-11-25T10:00:00", ip="1.1.1.1"):
    return {"txn_id": f"B{i}", "sender": s, "receiver": r, "amount": amt, "device_id": f"DEV-{s}",
            "ip": ip, "geo": "Pune", "timestamp": ts}


@pytest.fixture(autouse=True)
def restore():
    yield
    os.environ.pop("MULESHIELD_M2", None)
    importlib.reload(m2_bridge)


def test_off_by_default_changes_nothing():
    b = load("off")
    b.ingest(ev(1))                                   # silently ignored
    assert b.status() == {"mode": "off", "ingested": 0, "rejected": 0}
    with pytest.raises(RuntimeError, match="off"):
        b.subgraph("a@upi")


def test_memory_mode_mirrors_payments_and_serves_subgraph():
    b = load("memory")
    b.ingest(ev(1, "a@upi", "b@upi"))
    b.ingest(ev(2, "b@upi", "c@upi", ts="2026-11-25T10:01:00", ip="2.2.2.2"))
    g = b.subgraph("a@upi", "b@upi", hops=2)
    accounts = {n["key"] for n in g["nodes"] if n["type"] == "Account"}
    assert accounts == {"a@upi", "b@upi", "c@upi"}
    assert {"T:B1", "T:B2"} <= {e["id"] for e in g["edges"]}
    assert b.status()["ingested"] == 2 and b.status()["backend"] == "memory"


def test_shared_device_is_connected_through_the_device_node():
    b = load("memory")
    for i, s in enumerate(["m1@upi", "m2@upi", "m3@upi"]):
        e = ev(i, s, f"x{i}@upi", ip="9.9.9.9")
        e["device_id"] = "DEV-EMU"
        b.ingest(e)
    g = b.subgraph("m1@upi", "x0@upi", hops=2)
    assert {"m2@upi", "m3@upi"} <= {n["key"] for n in g["nodes"]}


def test_bad_event_is_counted_not_raised():
    b = load("memory")
    b.ingest(ev(1, ip="not-an-ip"))
    b.ingest(ev(2))
    assert b.status()["rejected"] == 1 and b.status()["ingested"] == 1


def test_broken_graph_service_never_breaks_scoring(monkeypatch):
    b = load("memory")

    def boom(*a, **k):
        raise ConnectionError("db down")

    monkeypatch.setattr("m2.factory.create_store", boom, raising=False)
    b._store, b._error = None, None
    b.ingest(ev(1))                                   # must not raise
    assert "error" in b.status()
    with pytest.raises(RuntimeError, match="could not start"):
        b.subgraph("a@upi")


def test_reset_clears_the_mirror():
    b = load("memory")
    b.ingest(ev(1))
    b.reset()
    assert b.status()["ingested"] == 0
    assert all(n["known"] is False for n in b.subgraph("a@upi", "b@upi")["nodes"])

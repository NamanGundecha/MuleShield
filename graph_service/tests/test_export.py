import json

from conftest import HOUR, MIN, SAMPLE, T0
from m2.export import export_file, export_subgraphs, to_networkx
from m2.memory_store import MemoryGraphStore
from m2.pipeline import IngestPipeline, read_events_file
from conftest import make_settings


def raw(txn, s, r, t, **kw):
    return {"txn_id": txn, "sender": s, "receiver": r, "amount": 10, "device_id": f"d_{s}",
            "ip": f"10.2.0.{ord(s[0]) % 200 + 1}", "timestamp": t, **kw}


def lines(path):
    return [json.loads(l) for l in open(path)]


def test_no_future_leakage(tmp_path):
    # file order is deliberately scrambled; export must sort by time
    events = [raw("t3", "a", "c", T0 + 2 * MIN), raw("t1", "a", "b", T0), raw("t2", "b", "c", T0 + MIN)]
    out = tmp_path / "o.jsonl"
    res = export_subgraphs(events, out, hops=2, window_minutes=60)
    rows = lines(out)
    assert res["written"] == 3 and [r["txn_id"] for r in rows] == ["t1", "t2", "t3"]
    first = rows[0]["subgraph"]
    assert {e["props"]["txn_id"] for e in first["edges"] if e["type"] == "TRANSACTED"} == {"t1"}
    for r in rows:   # every edge in a subgraph is at or before that transaction
        assert all(e["props"]["ts"] <= r["timestamp"] for e in r["subgraph"]["edges"])


def test_export_counts_invalid_and_duplicates(tmp_path):
    events = [raw("t1", "a", "b", T0), raw("t1", "a", "b", T0), {"txn_id": "bad"}]
    res = export_subgraphs(events, tmp_path / "o.jsonl")
    assert (res["written"], res["duplicates"], res["invalid"]) == (1, 1, 1)


def test_export_matches_live_replay(tmp_path):
    """The exported subgraph for the last transaction equals what the live store returns at that point."""
    out = tmp_path / "o.jsonl"
    export_file(SAMPLE, out, hops=3, window_minutes=60, max_nodes=200)
    last = lines(out)[-1]
    live = MemoryGraphStore(make_settings(backend="memory", edge_ttl_hours=1.0, max_nodes=200))
    IngestPipeline(live).process_stream(read_events_file(SAMPLE))
    sg = live.get_subgraph(last["sender"], last["receiver"], hops=3, window_minutes=60)
    strip = lambda s: ({n["id"] for n in s["nodes"]}, {e["id"] for e in s["edges"]})  # noqa: E731
    assert strip(sg) == strip(last["subgraph"])


def test_to_networkx():
    import pytest
    pytest.importorskip("networkx")
    st = MemoryGraphStore(make_settings(backend="memory"))
    IngestPipeline(st).process([raw("t1", "a", "b", T0), raw("t2", "b", "c", T0 + 1)])
    g = to_networkx(st.get_subgraph("a", "b", hops=2))
    assert g.nodes["A:a"]["type"] == "Account" and g.has_edge("A:a", "A:b") and g.has_edge("A:b", "A:c")
    types = sorted(d["type"] for _, d in g.nodes(data=True))
    assert types.count("Account") == 3 and types.count("Device") == 2 and types.count("IP") == 2
    assert g.graph["sender"] == "a"

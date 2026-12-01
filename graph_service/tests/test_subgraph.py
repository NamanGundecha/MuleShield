from conftest import HOUR, MIN, T0, edge_pairs, ev, node_ids
from m2.models import uid

A = lambda k: uid("Account", k)  # noqa: E731


def chain(store, names, step=MIN):
    store.upsert_many([ev(f"c{i}", names[i], names[i + 1], t=T0 + i * step) for i in range(len(names) - 1)])


def test_hop_limits_on_a_chain(store):
    # sender s -> x -> y -> z -> w ; receiver r is unknown. Devices/IPs are unique so they only add leaf nodes.
    chain(store, ["s", "x", "y", "z", "w"])
    accounts = lambda sg: {n["key"] for n in sg["nodes"] if n["type"] == "Account"}  # noqa: E731
    assert accounts(store.get_subgraph("s", "r", hops=0)) == {"s", "r"}
    assert accounts(store.get_subgraph("s", "r", hops=1)) == {"s", "r", "x"}
    assert accounts(store.get_subgraph("s", "r", hops=2)) == {"s", "r", "x", "y"}
    assert accounts(store.get_subgraph("s", "r", hops=3)) == {"s", "r", "x", "y", "z"}


def test_hop_labels_are_shortest_distances(store):
    chain(store, ["s", "x", "y", "z"])
    sg = store.get_subgraph("s", "r", hops=3)
    hop = {n["key"]: n["hop"] for n in sg["nodes"] if n["type"] == "Account"}
    assert hop == {"s": 0, "r": 0, "x": 1, "y": 2, "z": 3}


def test_unknown_accounts_are_cold_start_not_errors(store):
    sg = store.get_subgraph("ghost1", "ghost2", hops=3)
    assert [n["known"] for n in sg["nodes"]] == [False, False] and sg["edges"] == []
    store.upsert_many([ev("t1", "a", "b")])
    sg = store.get_subgraph("a", "ghost", hops=2)
    known = {n["key"]: n["known"] for n in sg["nodes"] if n["type"] == "Account"}
    assert known == {"a": True, "b": True, "ghost": False}


def test_shared_device_links_accounts_that_never_transacted(store):
    store.upsert_many([ev("t1", "m1", "x1", dev="emu", ip="10.5.5.5"),
                       ev("t2", "m2", "x2", dev="emu", ip="10.5.5.6"),
                       ev("t3", "m3", "x3", dev="emu", ip="10.5.5.7")])
    sg = store.get_subgraph("m1", "x1", hops=2)
    ids = node_ids(sg)
    assert {A("m2"), A("m3")} <= ids and uid("Device", "emu") in ids   # reachable through the device
    hop = {n["id"]: n["hop"] for n in sg["nodes"]}
    assert hop[uid("Device", "emu")] == 1 and hop[A("m2")] == 2
    assert A("m2") not in node_ids(store.get_subgraph("m1", "x1", hops=1))   # needs 2 hops


def test_shared_ip_links_accounts_too(store):
    store.upsert_many([ev("t1", "p", "x", dev="d1", ip="10.6.6.6"), ev("t2", "q", "y", dev="d2", ip="10.6.6.6")])
    assert A("q") in node_ids(store.get_subgraph("p", "x", hops=2))


def test_cycle_closing_edge_between_outer_nodes_is_returned(store):
    # s->p, s->q, p->q: with hops=1 the edge p->q joins two outer nodes and only the final pass finds it.
    store.upsert_many([ev("t1", "s", "p", t=T0), ev("t2", "s", "q", t=T0 + 1), ev("t3", "p", "q", t=T0 + 2)])
    sg = store.get_subgraph("s", "zz", hops=1)
    assert (A("p"), A("q")) in edge_pairs(sg, "TRANSACTED")


def test_directed_cycle_is_fully_visible(store):
    store.upsert_many([ev("t1", "c1", "c2", t=T0), ev("t2", "c2", "c3", t=T0 + MIN), ev("t3", "c3", "c1", t=T0 + 2 * MIN)])
    pairs = edge_pairs(store.get_subgraph("c1", "c2", hops=2), "TRANSACTED")
    assert pairs == {(A("c1"), A("c2")), (A("c2"), A("c3")), (A("c3"), A("c1"))}


def test_edge_direction_and_props_preserved(store):
    store.upsert_many([ev("t1", "a", "b", 4999.0, geo="Nagpur")])
    e = [e for e in store.get_subgraph("a", "b", hops=1)["edges"] if e["type"] == "TRANSACTED"][0]
    assert (e["source"], e["target"]) == (A("a"), A("b"))
    assert e["props"]["amount"] == 4999.0 and e["props"]["txn_id"] == "t1" and e["props"]["geo"] == "Nagpur"
    assert e["props"]["ts"] == T0


def test_window_filters_old_edges_relative_to_newest_event(store):
    store.upsert_many([ev("old", "a", "b", t=T0), ev("new", "a", "c", t=T0 + 3 * HOUR)])
    full = {n["key"] for n in store.get_subgraph("a", "zz", hops=1)["nodes"] if n["type"] == "Account"}
    assert {"b", "c"} <= full
    recent = {n["key"] for n in store.get_subgraph("a", "zz", hops=1, window_minutes=60)["nodes"] if n["type"] == "Account"}
    assert "c" in recent and "b" not in recent
    assert store.get_subgraph("a", "zz", window_minutes=60)["watermark_ms"] == T0 + 3 * HOUR


def test_max_nodes_truncates_and_flags(store):
    store.upsert_many([ev(f"t{i}", "hub", f"leaf{i}", t=T0 + i) for i in range(30)])
    sg = store.get_subgraph("hub", "leaf0", hops=2, max_nodes=10)
    assert sg["meta"]["truncated"] is True and sg["meta"]["node_count"] <= 10
    assert store.get_subgraph("hub", "leaf0", hops=2, max_nodes=1000)["meta"]["truncated"] is False


def test_per_node_edge_cap_keeps_only_recent_edges_and_reports_it(store):
    store.upsert_many([ev(f"t{i}", "hub", f"leaf{i:02d}", t=T0 + i) for i in range(30)])
    sg = store.get_subgraph("hub", "zz", hops=1, max_edges_per_node=5)
    leaves = {n["key"] for n in sg["nodes"] if n["key"].startswith("leaf")}
    # The cap is per node across ALL edge types (the hub's device/IP edges also take slots),
    # so we only guarantee: few leaves, and they are among the newest.
    assert 1 <= len(leaves) <= 5
    assert leaves <= {f"leaf{i:02d}" for i in range(25, 30)}
    assert sg["meta"]["capped_nodes"] >= 1


def test_hops_clamped_to_configured_maximum(mem_factory):
    st = mem_factory(max_hops=2)
    chain(st, ["s", "x", "y", "z", "w"])
    sg = st.get_subgraph("s", "r", hops=5)
    assert sg["hops"] == 2 and A("z") not in node_ids(sg)


def test_same_sender_and_receiver_seed_is_fine(store):
    store.upsert_many([ev("t1", "a", "b")])
    sg = store.get_subgraph("a", "a", hops=1)
    assert sum(1 for n in sg["nodes"] if n["key"] == "a") == 1


def test_meta_and_ordering(store):
    chain(store, ["s", "x", "y"])
    sg = store.get_subgraph("s", "x", hops=2)
    m = sg["meta"]
    assert m["node_count"] == len(sg["nodes"]) and m["edge_count"] == len(sg["edges"])
    assert m["latency_ms"] >= 0 and m["backend"] == store.backend
    hops = [n["hop"] for n in sg["nodes"]]
    assert hops == sorted(hops)
    ts = [e["props"]["ts"] for e in sg["edges"]]
    assert ts == sorted(ts)

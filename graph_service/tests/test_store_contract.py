"""Behaviour every GraphStore backend must satisfy (runs on memory, and on Neo4j when opted in)."""
from conftest import DAY, HOUR, MIN, T0, edge_pairs, ev, node_ids
from m2.models import uid


def test_upsert_creates_expected_nodes_and_edges(store):
    new = store.upsert_many([ev("t1", "a", "b", 250.0, sender_upi="a@upi", receiver_upi="b@upi", geo="Pune")])
    assert new == 1
    s = store.stats()
    assert s["nodes"] == {"Account": 2, "Device": 1, "IP": 1, "UPI": 2}
    assert s["edges"] == {"TRANSACTED": 1, "LOGGED_IN": 2, "HAS_UPI": 2}
    assert s["watermark_ms"] == T0
    a = store.get_account("a")["props"]
    assert a["out_count"] == 1 and a["out_amount"] == 250.0 and a["in_count"] == 0
    assert store.get_account("b")["props"]["in_amount"] == 250.0
    assert store.get_account("nobody") is None


def test_duplicate_txn_id_is_a_no_op(store):
    e = ev("t1", "a", "b", 100.0)
    assert store.upsert_many([e]) == 1
    assert store.upsert_many([e, e]) == 0
    assert store.stats()["edges"]["TRANSACTED"] == 1
    assert store.get_account("a")["props"]["out_count"] == 1


def test_account_time_fields_and_dormancy_facts(store):
    store.upsert_many([ev("t1", "a", "b", t=T0)])
    store.upsert_many([ev("t2", "a", "b", t=T0 + 2 * HOUR)])           # short gap: not a wake-up
    p = store.get_account("a")["props"]
    assert p["first_seen"] == T0 and p["last_seen"] == T0 + 2 * HOUR and p["prev_seen"] == T0
    assert "wake_gap_ms" not in p

    store.upsert_many([ev("t3", "b", "a", t=T0 + 40 * DAY)])           # 40 days quiet -> wake-up
    p = store.get_account("a")["props"]
    assert p["wake_ts"] == T0 + 40 * DAY
    assert p["wake_gap_ms"] == 40 * DAY - 2 * HOUR

    store.upsert_many([ev("t4", "a", "b", t=T0 + 40 * DAY + MIN)])     # next event must NOT erase it
    p = store.get_account("a")["props"]
    assert p["prev_seen"] == T0 + 40 * DAY                              # prev_seen moved on...
    assert p["wake_gap_ms"] == 40 * DAY - 2 * HOUR and p["wake_ts"] == T0 + 40 * DAY  # ...wake facts stay


def test_out_of_order_event_does_not_corrupt_last_seen(store):
    store.upsert_many([ev("t2", "a", "b", t=T0 + HOUR)])
    store.upsert_many([ev("t1", "a", "b", t=T0)])                       # late arrival
    p = store.get_account("a")["props"]
    assert p["last_seen"] == T0 + HOUR and p["first_seen"] == T0
    assert store.watermark() == T0 + HOUR


def test_clear_empties_everything(store):
    store.upsert_many([ev("t1", "a", "b")])
    store.clear()
    s = store.stats()
    assert sum(s["nodes"].values()) == 0 and sum(s["edges"].values()) == 0 and s["watermark_ms"] == 0


def test_login_edge_aggregates_repeat_sessions(store):
    store.upsert_many([ev("t1", "a", "b", t=T0, dev="d1", ip="10.9.9.9"),
                       ev("t2", "a", "c", t=T0 + MIN, dev="d1", ip="10.9.9.9")])
    sg = store.get_subgraph("a", "b", hops=1)
    login = [e for e in sg["edges"] if e["type"] == "LOGGED_IN" and e["target"] == "D:d1"]
    assert len(login) == 1 and login[0]["props"]["count"] == 2
    assert login[0]["props"]["first_ts"] == T0 and login[0]["props"]["ts"] == T0 + MIN


def test_expire_removes_old_edges_orphans_but_keeps_accounts(store):
    store.upsert_many([ev("old", "a", "b", t=T0, dev="dev_old", ip="10.7.7.7", sender_upi="a@upi")])
    store.upsert_many([ev("new", "c", "d", t=T0 + 30 * HOUR)])          # watermark moves 30 h ahead
    res = store.expire()                                                 # edge TTL default 24 h (event clock)
    assert res["edges_removed"] >= 3                                     # TRANSACTED + 2 LOGGED_IN (+HAS_UPI)
    s = store.stats()
    assert s["edges"]["TRANSACTED"] == 1                                 # only the new one survives
    assert s["nodes"]["Account"] == 4                                    # accounts kept for dormancy history
    assert s["nodes"]["UPI"] == 0                                        # orphans removed
    assert store.get_account("a") is not None
    ids = node_ids(store.get_subgraph("a", "b", hops=2))
    assert uid("Device", "dev_old") not in ids


def test_expire_drops_accounts_after_account_ttl(mem_factory):
    st = mem_factory(account_ttl_days=10.0)
    st.upsert_many([ev("old", "a", "b", t=T0), ev("new", "c", "d", t=T0 + 30 * DAY)])
    st.expire()
    assert st.get_account("a") is None and st.get_account("c") is not None


def test_ping(store):
    assert store.ping() is True


def test_edge_ids_and_props_are_identical_across_backends(store):
    """Stable, readable edge ids (never backend-specific ids), and no null-valued properties."""
    store.upsert_many([ev("t1", "a", "b", 5.0, dev="d1", ip="10.3.3.3", sender_upi="a@upi")])   # no geo
    sg = store.get_subgraph("a", "b", hops=1)
    ids = {e["type"]: e["id"] for e in sg["edges"]}
    assert ids["TRANSACTED"] == "T:t1"
    assert {e["id"] for e in sg["edges"] if e["type"] == "LOGGED_IN"} == {"L:A:a|D:d1", "L:A:a|I:10.3.3.3"}
    assert ids["HAS_UPI"] == "H:A:a|U:a@upi"
    for e in sg["edges"]:
        assert all(v is not None for v in e["props"].values()), e
    tx = [e for e in sg["edges"] if e["type"] == "TRANSACTED"][0]
    assert "geo" not in tx["props"]

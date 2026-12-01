"""The sample file contains one example of every pattern; the graph must expose each to M3/M4."""
from conftest import DAY, edge_pairs, node_ids
from m2.models import uid

A = lambda k: uid("Account", k)  # noqa: E731


def accounts(sg):
    return {n["key"] for n in sg["nodes"] if n["type"] == "Account"}


def test_fan_out_victim_reaches_all_ten_mules_in_one_hop(sample_store):
    sg = sample_store.get_subgraph("victim_01", "mule_01", hops=1)
    assert {f"mule_{i:02d}" for i in range(1, 11)} <= accounts(sg)
    sg2 = sample_store.get_subgraph("victim_01", "mule_01", hops=2)
    assert "cashout_01" in accounts(sg2)                   # the layer behind the mules


def test_all_mules_pay_the_same_cashout_account(sample_store):
    pairs = edge_pairs(sample_store.get_subgraph("cashout_01", "mule_01", hops=1), "TRANSACTED")
    assert {(A(f"mule_{i:02d}"), A("cashout_01")) for i in range(1, 11)} <= pairs


def test_shared_emulator_device_cluster(sample_store):
    sg = sample_store.get_subgraph("mule_01", "cashout_01", hops=1)
    dev = uid("Device", "dev_emu_01")
    users = {e["source"] for e in sg["edges"] if e["type"] == "LOGGED_IN" and e["target"] == dev}
    assert users == {A(f"mule_{i:02d}") for i in range(1, 5)}
    ips = {e["target"] for e in sg["edges"] if e["type"] == "LOGGED_IN" and e["target"].startswith("I:103.21.5.9")}
    assert ips                                              # shared IP shows up as well


def test_fan_in_collector_has_eight_distinct_senders(sample_store):
    pairs = edge_pairs(sample_store.get_subgraph("mule_hub_01", "cashout_01", hops=1), "TRANSACTED")
    senders = {s for s, t in pairs if t == A("mule_hub_01")}
    assert senders == {A(f"victim_{i:02d}") for i in range(2, 10)}


def test_circular_flow_is_visible(sample_store):
    pairs = edge_pairs(sample_store.get_subgraph("cyc_a", "cyc_b", hops=2), "TRANSACTED")
    assert {(A("cyc_a"), A("cyc_b")), (A("cyc_b"), A("cyc_c")), (A("cyc_c"), A("cyc_a"))} <= pairs


def test_dormant_account_wakeup_is_recorded(sample_store):
    p = sample_store.get_account("dorm_01")["props"]
    assert p["wake_gap_ms"] >= 59 * DAY                    # ~60 days of silence before waking up
    assert p["in_amount"] == 95000.0 and p["out_amount"] == 94500.0
    # the sender's old edge is outside any 24 h window, but the facts live on the node
    sg = sample_store.get_subgraph("victim_10", "dorm_01", hops=1, window_minutes=24 * 60)
    amounts = [e["props"]["amount"] for e in sg["edges"] if e["type"] == "TRANSACTED"]
    assert 95000.0 in amounts and 500.0 not in amounts


def test_kirana_merchant_is_a_high_in_degree_node_with_small_amounts(sample_store):
    p = sample_store.get_account("kirana_01")["props"]
    assert p["in_count"] == 40 and p["out_count"] == 0 and p["in_amount"] / p["in_count"] < 500


def test_ttl_keeps_dormant_account_history(sample_store):
    sample_store.expire()
    p = sample_store.get_account("dorm_01")["props"]       # old edges gone, node and wake facts survive
    assert "wake_gap_ms" in p and p["first_seen"] < p["last_seen"] - 59 * DAY


def test_labels_never_enter_the_graph(sample_store):
    sg = sample_store.get_subgraph("victim_01", "mule_01", hops=3)
    blob = str(sg)
    assert "label" not in blob and "'mule'" not in blob.replace("mule_", "")

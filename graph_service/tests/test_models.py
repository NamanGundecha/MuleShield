import pytest
from pydantic import ValidationError

from m2.models import TxnEvent, to_cytoscape, to_epoch_ms, uid, uid_key, uid_type

BASE = dict(txn_id="t1", sender="a", receiver="b", amount=10, device_id="d", ip="10.0.0.1")


def test_timestamp_formats_agree():
    iso = to_epoch_ms("2026-11-01T10:00:00Z")
    assert to_epoch_ms("2026-11-01T10:00:00+00:00") == iso
    assert to_epoch_ms(iso) == iso                    # epoch ms
    assert to_epoch_ms(iso // 1000) == iso            # epoch seconds
    assert to_epoch_ms(str(iso)) == iso               # numeric string (CSV)
    assert to_epoch_ms("2026-11-01T15:30:00+05:30") == iso  # offset respected
    assert to_epoch_ms("2026-11-01T10:00:00") == iso  # naive treated as UTC


@pytest.mark.parametrize("bad", [True, 0, -5, "not a date", None, [1]])
def test_bad_timestamps_rejected(bad):
    with pytest.raises(ValidationError):
        TxnEvent(**BASE, timestamp=bad)


@pytest.mark.parametrize("field,value", [
    ("amount", 0), ("amount", -1), ("amount", "abc"), ("ip", "999.1.1.1"), ("ip", "not-an-ip"),
    ("txn_id", ""), ("sender", ""), ("device_id", ""),
])
def test_invalid_fields_rejected(field, value):
    with pytest.raises(ValidationError):
        TxnEvent(**{**BASE, field: value}, timestamp=1_700_000_000_000)


def test_self_transfer_rejected():
    with pytest.raises(ValidationError):
        TxnEvent(**{**BASE, "receiver": "a"}, timestamp=1_700_000_000_000)


def test_required_fields_missing():
    for f in ("txn_id", "sender", "receiver", "amount", "device_id", "ip"):
        d = {k: v for k, v in BASE.items() if k != f}
        with pytest.raises(ValidationError):
            TxnEvent(**d, timestamp=1_700_000_000_000)


def test_unknown_fields_ignored_so_labels_cannot_leak():
    e = TxnEvent(**BASE, timestamp=1_700_000_000_000, label="mule", is_mule=1)
    assert not hasattr(e, "label") and "label" not in e.model_dump()


def test_geo_variants():
    t = 1_700_000_000_000
    assert TxnEvent(**BASE, timestamp=t, geo={"lat": 19.07, "lon": 72.87}).geo == "19.0700,72.8700"
    assert TxnEvent(**BASE, timestamp=t, geo=[19.07, 72.87]).geo == "19.0700,72.8700"
    assert TxnEvent(**BASE, timestamp=t, geo="Pune").geo == "Pune"
    assert TxnEvent(**BASE, timestamp=t, geo="").geo is None
    with pytest.raises(ValidationError):
        TxnEvent(**BASE, timestamp=t, geo={"lat": 1})


def test_ipv6_normalised_and_whitespace_stripped():
    e = TxnEvent(**{**BASE, "ip": "2001:DB8:0:0:0:0:0:1", "sender": "  a  "}, timestamp=1_700_000_000_000)
    assert e.ip == "2001:db8::1" and e.sender == "a"


def test_uid_roundtrip_with_colons_in_key():
    u = uid("IP", "2001:db8::1")
    assert uid_type(u) == "IP" and uid_key(u) == "2001:db8::1"


def test_cytoscape_shape():
    sg = {"nodes": [{"id": "A:x", "key": "x", "type": "Account", "hop": 0, "known": True, "props": {"last_seen": 1}}],
          "edges": [{"id": "e1", "source": "A:x", "target": "A:y", "type": "TRANSACTED", "props": {"ts": 1}}]}
    out = to_cytoscape(sg)["elements"]
    assert out["nodes"][0]["data"]["label"] == "x" and out["edges"][0]["data"]["source"] == "A:x"


@pytest.mark.parametrize("bad_ts", [float("inf"), float("-inf"), float("nan"), 1e30, 5e12, "inf", "nan",
                                    "1e999", "9999-12-31T00:00:00Z", "0001-01-01T00:00:00Z"])
def test_out_of_range_and_non_finite_timestamps_raise_validation_error_only(bad_ts):
    with pytest.raises(ValidationError):          # never OverflowError / other exception types
        TxnEvent(**BASE, timestamp=bad_ts)


@pytest.mark.parametrize("bad_amount", [float("inf"), float("nan"), 1e12, 1e300, 0.001, 0.004])
def test_non_finite_huge_or_sub_paisa_amounts_rejected(bad_amount):
    with pytest.raises(ValidationError):
        TxnEvent(**{**BASE, "amount": bad_amount}, timestamp=1_700_000_000_000)


def test_amount_rounded_to_two_decimals():
    assert TxnEvent(**{**BASE, "amount": 10.126}, timestamp=1_700_000_000_000).amount == 10.13

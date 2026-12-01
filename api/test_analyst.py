"""
Checks for the v0.5 analyst platform: directory, case-aware map data, money trail, manual holds, batch ingest,
live feed, rules, metrics, request hardening, and the large dataset generator.
    cd api && python -m pytest -q test_analyst.py
Runs on a throw-away database loaded with the large dataset.
"""
import asyncio
import csv
import json
import os
import sys
import tempfile
from pathlib import Path

os.environ["MULESHIELD_DB"] = os.path.join(tempfile.mkdtemp(), "analyst.db")

import pytest  # noqa: E402

import main  # noqa: E402
import middleware  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "data_gen"))
import large  # noqa: E402


@pytest.fixture(scope="module", autouse=True)
def world():
    main.reset()
    main.replay(main.ReplayIn(path="data/transactions_large.csv"))
    yield
    main.reset()


def case_ids():
    return [c["id"] for c in main.list_alerts()]


# ------------------------------------------------------------------ data + directory
def test_datasets_and_places():
    ds = {d["id"]: d for d in main.datasets()}
    assert {"quick", "large"} <= set(ds) and ds["large"]["payments"] > 20000 > ds["quick"]["payments"]
    places = main.geo_places()
    assert len(places) >= 30 and all(-90 < p["lat"] < 90 and 60 < p["lon"] < 100 for p in places)


def test_directory_has_identity_and_never_leaks_labels():
    d = main.directory_list(limit=200)
    assert d["total"] > 1500
    for item in d["items"]:
        assert not ({"is_mule", "type", "label", "scenario"} & set(item))
        assert "@" in item["account"] and item["name"] and item["bank"] and item["city"]
    ident = main.DIR.get(d["items"][0]["account"])
    assert not ({"is_mule", "type"} & set(ident))


def test_directory_sort_filter_paging():
    top = main.directory_list(sort="risk", limit=10)["items"]
    assert [i["max_score"] for i in top] == sorted((i["max_score"] for i in top), reverse=True) and top[0]["max_score"] > 75
    page1, page2 = main.directory_list(limit=5, offset=0), main.directory_list(limit=5, offset=5)
    assert not ({i["account"] for i in page1["items"]} & {i["account"] for i in page2["items"]})
    name = top[0]["name"].split()[0]
    assert any(i["account"] == top[0]["account"] for i in main.directory_list(q=name, limit=200)["items"])
    assert all(i["flagged"] > 0 for i in main.directory_list(flagged_only=True, limit=200)["items"])
    city = top[0]["city"]
    assert all(i["city"] == city for i in main.directory_list(city=city, limit=200)["items"])
    with pytest.raises(main.HTTPException) as e:
        main.directory_list(sort="nope")
    assert e.value.status_code == 422


def test_profile_includes_identity():
    acc = main.directory_list(limit=1)["items"][0]["account"]
    p = main.account_profile(acc)
    assert p["identity"]["name"] and p["identity"]["bank"] and p["identity"]["kyc_level"] in ("full", "min")


# ---------------------------------------------------------------------- map data
def test_geo_summary_is_case_aware():
    overall = main.geo_summary()
    ids = case_ids()
    maps = [main.geo_summary(alert_id=i) for i in ids]
    assert all("focus" in m and m["focus"]["payments"] > 0 for m in maps) and "focus" not in overall
    # different cases must not all draw the same map
    assert len({json.dumps(m["flows"], sort_keys=True) for m in maps}) > 3
    for m in maps:
        assert sum(f["count"] for f in m["flows"]) <= m["focus"]["payments"]
        touched = set(m["focus"]["cities"])
        assert all(f["from"] in touched and f["to"] in touched for f in m["flows"])


def test_geo_summary_for_one_account():
    acc = main.directory_list(limit=1)["items"][0]["account"]
    m = main.geo_summary(account=acc)
    assert m["focus"]["label"] == acc and m["focus"]["payments"] > 0


# ------------------------------------------------------------------- money trail
def test_case_trail_adds_up():
    for cid in case_ids()[:6]:
        t = main.case_trail(cid)
        rows = main.S.conn.execute("SELECT amount, action FROM transactions WHERE alert_id=?", (cid,)).fetchall()
        assert t["payments"] == len(rows) and abs(t["total_moved"] - sum(r["amount"] for r in rows)) < 0.01
        assert t["stopped"] + t["held"] <= t["total_moved"] + 0.01 and t["duration_s"] >= 0
        assert {a["role"] for a in t["accounts"]} <= {"entry", "relay", "exit"}
        assert t["hub"] is None or any(a["account"] == t["hub"] and a["role"] == "relay" for a in t["accounts"])
    with pytest.raises(main.HTTPException) as e:
        main.case_trail(99999)
    assert e.value.status_code == 404


def test_fanout_case_has_entry_relay_and_exit():
    found = False
    for cid in case_ids():
        t = main.case_trail(cid)
        if t["hub"] and {"entry", "relay", "exit"} <= {a["role"] for a in t["accounts"]} and t["payments"] >= 10:
            found = True
            assert t["duration_s"] < 600
    assert found, "expected at least one mule ring with an entry, a relay and an exit"


# ------------------------------------------------------------------------ holds
def test_manual_hold_and_release_are_logged():
    acc = next(i["account"] for i in main.directory_list(limit=200)["items"] if i["status"] == "normal")
    main.set_account_hold(acc, main.HoldIn(status="watch", reason="seen in a complaint"))
    assert main.account_profile(acc)["status"] == "watch"
    assert main.audit_trail(1)[0]["action"] == "account_hold" and "complaint" in main.audit_trail(1)[0]["detail"]
    main.set_account_hold(acc, main.HoldIn(status="normal"))
    assert main.account_profile(acc)["status"] == "normal"
    with pytest.raises(main.HTTPException) as e:
        main.set_account_hold(acc, main.HoldIn(status="exploded"))
    assert e.value.status_code == 422
    with pytest.raises(main.HTTPException) as e:
        main.set_account_hold("ghost@upi", main.HoldIn(status="watch"))
    assert e.value.status_code == 404


# ------------------------------------------------------------------------- batch
def _event(i, **kw):
    ev = {"txn_id": f"BATCH{i:04d}", "sender": "batch.a@upi", "receiver": "batch.b@upi", "amount": 120.5, "device_id": "DEV-BATCH",
          "ip": "10.0.0.1", "geo": "Pune", "timestamp": "2026-12-01T10:00:00"}
    ev.update(kw)
    return ev


def test_batch_reports_each_row():
    rows = [_event(1), _event(2), _event(1), _event(3, amount=-5), _event(4, sender="batch.b@upi")]
    out = main.post_batch(main.BatchIn(transactions=rows))
    assert (out["processed"], out["duplicates"], out["invalid"]) == (2, 1, 2)
    assert [r["status"] for r in out["results"]] == ["processed", "processed", "duplicate", "invalid", "invalid"]
    assert "amount" in out["results"][3]["error"]
    with pytest.raises(Exception):
        main.BatchIn(transactions=[_event(i) for i in range(501)])


# ------------------------------------------------------------- feed, rules, stats
def test_feed_is_incremental_and_flagged_only():
    first = main.feed(after=0, limit=100)
    assert first["items"] and all(i["score"] > 40 for i in first["items"]) and first["items"][0]["seq"] < first["items"][-1]["seq"]
    assert main.feed(after=first["last"])["items"] == []
    newest = main.feed(newest=True, limit=5)
    assert len(newest["items"]) == 5 and newest["items"][-1]["seq"] >= first["items"][-1]["seq"]
    assert [i["seq"] for i in newest["items"]] == sorted(i["seq"] for i in newest["items"])


def test_rules_match_live_configuration():
    import features
    r = main.rules()
    assert [b["name"] for b in r["bands"]] == ["approve", "warn", "block"] and len(r["detectors"]) == 4
    fan = next(d for d in r["detectors"] if d["id"] == "fan_velocity")
    assert fan["thresholds"]["min_accounts"] == features.FAN_MIN_ACCOUNTS


def test_stats_money_and_transaction_filters():
    s = main.stats()
    sql = main.S.conn.execute("SELECT SUM(amount) FROM transactions WHERE action='block'").fetchone()[0]
    assert abs(s["amount_blocked"] - sql) < 0.01 and s["amount_total"] > s["amount_blocked"] > 0
    big = main.list_transactions(limit=50, min_amount=50000)
    assert big and all(t["amount"] >= 50000 for t in big)
    a, b = main.list_transactions(limit=5, offset=0), main.list_transactions(limit=5, offset=5)
    assert not ({t["txn_id"] for t in a} & {t["txn_id"] for t in b})
    city = a[0]["geo"]
    assert all(t["geo"] == city for t in main.list_transactions(limit=20, city=city))


def test_metrics_and_health():
    text = main.metrics().body.decode()
    assert 'muleshield_payments{action="block"}' in text and "muleshield_cases_open" in text
    assert main.health_live()["status"] == "alive" and main.health_ready()["status"] == "ready"


# --------------------------------------------------------------------- middleware
def run_asgi(app, method="GET", path="/", headers=(), client=("1.2.3.4", 1)):
    sent = []

    async def receive():
        return {"type": "http.request", "body": b""}

    async def send(msg):
        sent.append(msg)

    scope = {"type": "http", "method": method, "path": path, "client": client, "headers": [(k.lower().encode(), v.encode()) for k, v in headers]}
    asyncio.run(app(scope, receive, send))
    start = next(m for m in sent if m["type"] == "http.response.start")
    return start["status"], {k.decode(): v.decode() for k, v in start["headers"]}


async def ok_app(scope, receive, send):
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"ok"})


def test_request_context_adds_headers_and_counts():
    before = sum(middleware.METRICS["requests"].values())
    status, h = run_asgi(middleware.RequestContext(ok_app), headers=[("x-request-id", "abc123")])
    assert status == 200 and h["x-request-id"] == "abc123" and float(h["x-response-time-ms"]) >= 0 and h["x-content-type-options"] == "nosniff"
    assert sum(middleware.METRICS["requests"].values()) == before + 1


def test_rate_limiter_blocks_writes_only():
    t = [0.0]
    app = middleware.RateLimiter(ok_app, per_minute=3, clock=lambda: t[0])
    assert [run_asgi(app, "POST")[0] for _ in range(4)] == [200, 200, 200, 429]
    assert run_asgi(app, "GET")[0] == 200                                   # reads are never limited
    assert run_asgi(app, "POST", client=("9.9.9.9", 1))[0] == 200           # another client has its own budget
    t[0] = 61.0
    assert run_asgi(app, "POST")[0] == 200                                  # the window slides


def test_api_key_guard():
    app = middleware.ApiKeyGuard(ok_app, api_key="s3cret")
    assert run_asgi(app, "POST")[0] == 401
    assert run_asgi(app, "POST", headers=[("x-api-key", "wrong")])[0] == 401
    assert run_asgi(app, "POST", headers=[("x-api-key", "s3cret")])[0] == 200
    assert run_asgi(app, "GET")[0] == 200
    assert run_asgi(middleware.ApiKeyGuard(ok_app, api_key=""), "POST")[0] == 200   # off by default


# ----------------------------------------------------------------------- generator
def test_large_generator_is_deterministic_and_clean(tmp_path):
    a, b = large.build_large(7, scale=0.1), large.build_large(7, scale=0.1)
    assert [t["txn_id"] + t["sender"] + str(t["amount"]) for t in a.txns] == [t["txn_id"] + t["sender"] + str(t["amount"]) for t in b.txns]
    assert len(a.accounts) == len(set(a.accounts)) and not any("mule" in x for x in a.accounts)     # ids do not reveal mules
    mules = {k for k, v in a.accounts.items() if v["is_mule"]}
    assert mules and {t["sender"] for t in a.txns if t["label"]} - mules <= set(a.accounts)
    large.write_all(a, str(tmp_path))
    rows = list(csv.DictReader(open(tmp_path / "accounts_large.csv")))
    assert {"name", "bank", "state", "kyc_level", "account_age_days", "phone"} <= set(rows[0])


def test_datasets_stay_separate_with_replace():
    """Loading one dataset with replace=True must not carry anything over from the other."""
    big = main.replay(main.ReplayIn(path="data/transactions_large.csv", replace=True))
    assert big["stats"]["transactions"] == 27972 and big["stats"]["dataset"] == "data/transactions_large.csv"
    small = main.replay(main.ReplayIn(path="data/transactions.csv", replace=True))
    assert small["stats"]["transactions"] == 5198 and small["stats"]["dataset"] == "data/transactions.csv"
    assert small["stats"]["open_cases"] == 5
    assert main.search_accounts(q="mule0")                      # quick-demo accounts exist
    assert not main.search_accounts(q="ananya")                 # large-dataset accounts are gone
    both = main.replay(main.ReplayIn(path="data/transactions_large.csv"))   # appending is still possible, and is labelled
    assert both["stats"]["dataset"] == "mixed"
    main.replay(main.ReplayIn(path="data/transactions_large.csv", replace=True))   # leave the large data for any later test

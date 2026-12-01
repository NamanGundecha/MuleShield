"""
Checks for the v0.4 analyst tools (timeline, map data, account profile, search, audit trail, CSV export).
    cd api && python -m pytest -q test_extras.py
Calls the endpoint functions directly on a throw-away database loaded with the demo data.
"""
import csv
import io
import os
import tempfile

os.environ["MULESHIELD_DB"] = os.path.join(tempfile.mkdtemp(), "extras.db")

import pytest  # noqa: E402

import main  # noqa: E402


@pytest.fixture(scope="module", autouse=True)
def demo():
    main.reset()
    main.replay(main.ReplayIn())
    yield
    main.reset()


def rows(resp):
    return list(csv.reader(io.StringIO(resp.body.decode())))


def test_health_reports_version_and_count():
    h = main.health()
    assert h["version"] == main.VERSION and h["transactions"] == 5198 and h["uptime_s"] >= 0


def test_timeline_adds_up_to_all_payments():
    day = main.timeline("day", 500)
    assert sum(p["approved"] + p["warned"] + p["blocked"] for p in day["points"]) == 5198
    hours = main.timeline("hour", 5)
    assert len(hours["points"]) == 5 and [p["t"] for p in hours["points"]] == sorted(p["t"] for p in hours["points"])


def test_timeline_rejects_unknown_bucket():
    with pytest.raises(main.HTTPException) as e:
        main.timeline("week")
    assert e.value.status_code == 422


def test_geo_summary_cities_and_flows():
    g = main.geo_summary()
    assert sum(c["payments"] for c in g["cities"]) == 5198
    assert {"Mumbai", "Delhi", "Bengaluru"} <= {c["city"] for c in g["cities"]}
    assert g["flows"] and all(f["from"] != f["to"] and f["count"] > 0 for f in g["flows"])
    case = main.list_alerts()[0]["id"]
    one = main.geo_summary(alert_id=case)
    assert sum(f["count"] for f in one["flows"]) <= sum(f["count"] for f in g["flows"])


def test_search_matches_prefix_only():
    hits = main.search_accounts("mule008")
    assert hits and all(h.startswith("mule008") for h in hits) and len(hits) <= 8
    assert main.search_accounts("   ") == [] and main.search_accounts("zzzz") == []


def test_account_profile():
    case = main.list_alerts()[0]
    acc = case["accounts"][0]
    p = main.account_profile(acc)
    assert p["account"] == acc and p["sent"]["count"] + p["received"]["count"] > 0
    assert p["first_seen"] <= p["last_seen"]
    assert p["max_score"] >= 0 and isinstance(p["devices"], list)
    with pytest.raises(main.HTTPException) as e:
        main.account_profile("nobody@upi")
    assert e.value.status_code == 404


def test_shared_device_ring_shows_shared_infrastructure():
    p = main.account_profile("mule0106@upi")             # the demo's emulator ring: six accounts, one device
    assert len(p["shares_infra_with"]) >= 4


def test_audit_trail_records_case_changes():
    cid = main.list_alerts()[0]["id"]
    main.update_alert(cid, main.CaseUpdate(status="investigating", notes="called the bank"))
    log = main.audit_trail(10)
    actions = [(x["action"], x["case_id"]) for x in log]
    assert ("case_status", cid) in actions and ("case_note", cid) in actions
    assert any("open to investigating" in x["detail"] for x in log)


def test_exports_are_valid_csv_and_neutralise_formulas():
    cid = main.list_alerts()[0]["id"]
    main.update_alert(cid, main.CaseUpdate(notes="=HYPERLINK(\"http://x\")"))
    cases = rows(main.export_cases())
    assert cases[0][0] == "case_id" and len(cases) - 1 == len(main.list_alerts())
    assert any(r[7].startswith("'=") for r in cases[1:])
    pay = rows(main.export_transactions(min_score=41))
    n = main.S.conn.execute("SELECT COUNT(*) FROM transactions WHERE score>=41").fetchone()[0]
    assert pay[0][0] == "txn_id" and len(pay) - 1 == n and n > 40
    assert all(int(r[6]) >= 41 for r in pay[1:])

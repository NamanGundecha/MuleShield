#!/usr/bin/env python3
"""
MuleShield: one command to check that the whole project works.

    python verify.py            full check (about 1-2 minutes)
    python verify.py --quick    skip the slow ML and live-server checks (about 10 seconds)

Every check prints PASS, FAIL or SKIP. SKIP means "could not run here" (almost always a missing package:
run `pip install -r requirements.txt`); it is never counted as a pass. Exit code 0 = no FAIL.

The expected numbers come from the team's own READMEs (Parts 1-5) for the demo data (seed 42).
Nothing here touches your real database: every run uses a temporary one.
"""
import argparse
import importlib.util
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PY = sys.executable
results = []

# What the READMEs say should happen on data/transactions.csv (seed 42)
EXPECT = dict(txns=5198, mule=71, approved=5157, warned=32, blocked=9, cases=5,
              rules_flag=(41, 0), rules_block=(9, 0), hybrid_flag=(71, 2), hybrid_blocked=71)


def record(status, name, detail=""):
    results.append(status)
    print(f"{status:5s} {name}" + (f"\n        {detail}" if detail else ""), flush=True)


def have(mod):
    return importlib.util.find_spec(mod) is not None


def run(cmd, cwd, env=None, timeout=300):
    e = dict(os.environ, **(env or {}))
    p = subprocess.run(cmd, cwd=str(cwd), env=e, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr)


def tmp_db():
    return os.path.join(tempfile.mkdtemp(), "verify.db")


# ------------------------------------------------------------------------------------ checks
def check_python():
    ok = sys.version_info >= (3, 10)
    record("PASS" if ok else "FAIL", f"Python {sys.version.split()[0]} (needs 3.10 or newer)")


def check_files():
    need = ["data_gen/generator.py", "detect/graph_builder.py", "detect/features.py", "detect/run_part2.py",
            "api/main.py", "api/db.py", "api/decision.py", "api/m2_bridge.py", "api/test_api.py",
            "dashboard/index.html", "dashboard/app.js", "dashboard/styles.css", "dashboard/vendor/cytoscape.min.js",
            "ml/ml_features.py", "ml/train.py", "ml/hybrid.py", "ml/mule_rf.joblib",
            "data/transactions.csv", "data/accounts.csv", "data/transactions_large.csv", "data/accounts_large.csv", "data/places.json", "data_gen/large.py", "api/directory.py", "api/middleware.py", "graph_service/src/m2/store_base.py", "requirements.txt"]
    missing = [f for f in need if not (ROOT / f).is_file()]
    record("FAIL" if missing else "PASS", f"all {len(need)} project files present",
           f"missing: {missing}" if missing else "")


def check_packages():
    need = ["networkx", "fastapi", "uvicorn", "httpx", "pytest", "sklearn", "joblib", "numpy", "jsonschema"]
    missing = [m for m in need if not have(m)]
    record("FAIL" if missing else "PASS", "required Python packages installed",
           f"missing: {missing}. Fix: pip install -r requirements.txt" if missing else "")
    return missing


def check_part1():
    out = Path(tempfile.mkdtemp())
    rc, text = run([PY, "generator.py", "--seed", "42", "--out", str(out)], ROOT / "data_gen")
    if rc != 0:
        return record("FAIL", "Part 1: data generator runs", text[-300:])
    same = all((out / f).read_bytes() == (ROOT / "data" / f).read_bytes() for f in ("transactions.csv", "accounts.csv"))
    if same:
        record("PASS", "Part 1: generator (seed 42) reproduces data/transactions.csv and accounts.csv exactly")
    else:
        record("WARN", "Part 1: generator runs, but data/ differs from a fresh seed-42 run",
               "fine if you changed the data on purpose; the numbers below then differ from the README")


def prf(text, label):
    m = re.search(label + r".*?TP=(\d+)\s+FP=(\d+)", text, re.S)
    return (int(m.group(1)), int(m.group(2))) if m else None


def check_part2():
    out = os.path.join(tempfile.mkdtemp(), "scored.csv")
    rc, text = run([PY, "run_part2.py", "--out", out], ROOT / "detect")
    if rc != 0:
        return record("FAIL", "Part 2: detectors run", text[-300:])
    flag, block = prf(text, r"flagged \(score"), prf(text, r"blocked \(score")
    ok = flag == EXPECT["rules_flag"] and block == EXPECT["rules_block"]
    record("PASS" if ok else "FAIL",
           "Part 2: detectors flag 41 of 71 mule payments, block 9, with 0 false alarms",
           "" if ok else f"got flagged(TP,FP)={flag} blocked(TP,FP)={block}; expected {EXPECT['rules_flag']} / {EXPECT['rules_block']}")


def check_ml():
    code = r'''
import csv, json, sys
from datetime import datetime
sys.path.insert(0, ".")
from hybrid import HybridEngine
eng = HybridEngine(); rows = sorted(csv.DictReader(open("../data/transactions.csv")), key=lambda r: r["timestamp"])
tp = fp = blocked = 0
for r in rows:
    ev = {k: r[k] for k in ("txn_id","sender","receiver","device_id","ip","geo","timestamp")}
    ev["amount"] = float(r["amount"]); ev["t"] = datetime.fromisoformat(r["timestamp"])
    s = eng.process(ev)["score"]; y = int(r["label"])
    if s >= 41: tp += y; fp += 1 - y
    if s >= 76 and y: blocked += 1
print(json.dumps(dict(tp=tp, fp=fp, blocked=blocked)))
'''
    rc, text = run([PY, "-c", code], ROOT / "ml", timeout=300)
    if rc != 0:
        return record("FAIL", "Part 5: saved ML model loads and scores", text[-400:] + "\n        (if sklearn versions differ: cd ml && python train.py)")
    lines = [ln for ln in text.splitlines() if ln.strip().startswith("{") and '"tp"' in ln]
    if not lines:
        return record("FAIL", "Part 5: ML check printed no result", text[-500:])
    got = json.loads(lines[-1])
    if "InconsistentVersionWarning" in text:
        record("WARN", "Part 5: model was saved with a different scikit-learn version",
               "works, but to be safe run: cd ml && python train.py")
    ok = (got["tp"], got["fp"]) == EXPECT["hybrid_flag"] and got["blocked"] == EXPECT["hybrid_blocked"]
    record("PASS" if ok else "FAIL", "Part 5: hybrid scorer flags all 71 mule payments (2 false alarms), 71 blocked",
           "" if ok else f"got {got}; expected flagged (TP,FP)={EXPECT['hybrid_flag']}, blocked={EXPECT['hybrid_blocked']}")


def pytest_check(name, cwd, args, expect_text=None, env=None):
    rc, text = run([PY, "-m", "pytest", "-q", "-p", "no:cacheprovider"] + args, cwd, env=env, timeout=300)
    tail = [ln for ln in text.strip().splitlines() if ln.strip()][-1:] or ["all passed"]
    ok = rc == 0 and (expect_text is None or expect_text in text)
    record("PASS" if ok else "FAIL", name, tail[0] if ok else text[-600:])


def api_snippet(env_extra, checks_hybrid=False):
    code = r'''
import json, os, sys
sys.path.insert(0, "api"); os.chdir("api")
from fastapi.testclient import TestClient
import main
c = TestClient(main.app)
st = c.post("/replay", json={}).json()["stats"]
out = dict(approved=st["approved"], warned=st["warned"], blocked=st["blocked"], cases=st["open_cases"])
out["health"] = c.get("/health").json()
out["root_has_dashboard"] = "MuleShield" in c.get("/").text
out["cytoscape_ok"] = c.get("/dashboard/vendor/cytoscape.min.js").status_code == 200
acct = c.get("/alerts").json()[0]["accounts"][0]
out["graph_ok"] = c.get("/graph", params={"account": acct, "hops": 2}).status_code == 200
r = c.get("/graph/m2", params={"sender": acct, "hops": 2})
out["m2_status"] = r.status_code
out["m2_nodes"] = len(r.json().get("nodes", [])) if r.status_code == 200 else 0
print(json.dumps(out))
'''
    rc, text = run([PY, "-c", code], ROOT, env=dict({"MULESHIELD_DB": tmp_db()}, **env_extra), timeout=300)
    if rc != 0:
        return None, text[-500:]
    return json.loads([l for l in text.splitlines() if l.startswith("{")][-1]), ""


def check_api_replay():
    got, err = api_snippet({})
    if got is None:
        return record("FAIL", "API (real FastAPI): replay + dashboard files served", err)
    ok = (got["approved"], got["warned"], got["blocked"], got["cases"]) == (
        EXPECT["approved"], EXPECT["warned"], EXPECT["blocked"], EXPECT["cases"])
    ok = ok and got["root_has_dashboard"] and got["cytoscape_ok"] and got["graph_ok"] and got["m2_status"] == 503
    record("PASS" if ok else "FAIL",
           "API (real FastAPI): replay gives 5157 approved / 32 warned / 9 blocked / 5 cases; dashboard + /graph work; /graph/m2 is off (503)",
           "" if ok else str(got))


def check_api_m2():
    got, err = api_snippet({"MULESHIELD_M2": "memory"})
    if got is None:
        return record("FAIL", "API + Member 2 graph service (MULESHIELD_M2=memory)", err)
    gs = got["health"].get("graph_service", {})
    ok = (got["blocked"], got["cases"]) == (EXPECT["blocked"], EXPECT["cases"]) and gs.get("ingested") == EXPECT["txns"] \
        and gs.get("rejected") == 0 and got["m2_status"] == 200 and got["m2_nodes"] > 0
    record("PASS" if ok else "FAIL",
           "API + Member 2 graph service on: scores unchanged, all 5198 payments mirrored, /graph/m2 returns a subgraph",
           "" if ok else str(got))


def check_api_hybrid():
    got, err = api_snippet({"MULESHIELD_SCORER": "hybrid"})
    if got is None:
        return record("FAIL", "API with hybrid scorer (MULESHIELD_SCORER=hybrid)", err)
    ok = got["blocked"] == EXPECT["hybrid_blocked"] and got["health"].get("scorer") == "hybrid"
    record("PASS" if ok else "FAIL", "API with hybrid scorer: 71 blocked, /health says hybrid", "" if ok else str(got))


def check_live_server():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    env = dict(os.environ, MULESHIELD_DB=tmp_db())
    proc = subprocess.Popen([PY, "-m", "uvicorn", "main:app", "--port", str(port), "--log-level", "warning"],
                            cwd=str(ROOT / "api"), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    base = f"http://127.0.0.1:{port}"
    try:
        up = False
        for _ in range(60):
            try:
                urllib.request.urlopen(base + "/health", timeout=1).read()
                up = True
                break
            except Exception:  # noqa: BLE001
                if proc.poll() is not None:
                    break
                time.sleep(0.5)
        if not up:
            return record("FAIL", "live server: uvicorn starts and answers /health", (proc.stdout.read() if proc.poll() is not None else "timeout")[-500:])
        req = urllib.request.Request(base + "/replay", data=b"{}", headers={"content-type": "application/json"}, method="POST")
        urllib.request.urlopen(req, timeout=120).read()
        st = json.load(urllib.request.urlopen(base + "/stats", timeout=10))
        page = urllib.request.urlopen(base + "/dashboard/", timeout=10).read().decode()
        ok = st["transactions"] == EXPECT["txns"] and st["blocked"] == EXPECT["blocked"] and "MuleShield" in page
        record("PASS" if ok else "FAIL", "live server: `uvicorn main:app` starts, replay works, dashboard page is served",
               "" if ok else f"stats={st}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def check_js():
    rc, out = run(["node", "--check", str(ROOT / "dashboard" / "app.js")], ROOT)
    record("PASS" if rc == 0 else "FAIL", "dashboard JavaScript has no syntax errors", out[-300:] if rc else "")


# ------------------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true", help="skip the slow ML and live-server checks")
    a = ap.parse_args()
    print(f"MuleShield verification  ({ROOT})\n")

    check_python()
    check_files()
    missing = check_packages()

    check_part1()
    if have("networkx"):
        check_part2()
    else:
        record("SKIP", "Part 2: detectors", "networkx is not installed")

    ml_ok = all(have(m) for m in ("sklearn", "joblib", "numpy", "networkx"))
    if a.quick:
        record("SKIP", "Part 5: ML model check", "--quick")
    elif ml_ok:
        check_ml()
    else:
        record("SKIP", "Part 5: ML model check", "scikit-learn / joblib / numpy not installed")

    api_ok = all(have(m) for m in ("fastapi", "httpx", "pytest", "networkx"))
    if api_ok:
        pytest_check("API tests (api/test_api.py): 8 tests pass", ROOT / "api", ["test_api.py"], "8 passed")
        pytest_check("Analyst tools tests (api/test_extras.py): 9 tests pass", ROOT / "api", ["test_extras.py"], "9 passed")
        pytest_check("Analyst platform tests (api/test_analyst.py): 19 tests pass", ROOT / "api", ["test_analyst.py"], "19 passed")
        check_api_replay()
        check_api_m2()
        if a.quick:
            record("SKIP", "API with hybrid scorer", "--quick")
        elif ml_ok:
            check_api_hybrid()
    else:
        for n in ("API tests (api/test_api.py)", "Analyst tools tests (api/test_extras.py)", "Analyst platform tests (api/test_analyst.py)", "API (real FastAPI): replay + dashboard files", "API + Member 2 graph service"):
            record("SKIP", n, "fastapi / httpx not installed (pip install -r requirements.txt)")
    if not api_ok or a.quick or not have("uvicorn"):
        record("SKIP", "live server: uvicorn starts and serves the dashboard",
               "--quick" if a.quick else "fastapi / uvicorn not installed")
    else:
        check_live_server()

    if have("pytest") and have("pydantic"):
        pytest_check("Member 2 bridge tests (api/test_m2_bridge.py): 6 tests pass", ROOT / "api", ["test_m2_bridge.py"], "6 passed")
        if have("jsonschema"):
            pytest_check("Member 2 graph service tests (graph_service/tests)", ROOT / "graph_service", [])
        else:
            record("SKIP", "Member 2 graph service tests", "jsonschema not installed")
    else:
        record("SKIP", "Member 2 tests", "pytest / pydantic not installed")

    if _has_node():
        check_js()
    else:
        record("SKIP", "dashboard JavaScript syntax check", "node is not installed (optional)")

    n_fail, n_skip, n_pass = results.count("FAIL"), results.count("SKIP"), results.count("PASS")
    print(f"\n{n_pass} passed, {n_fail} failed, {n_skip} skipped, {results.count('WARN')} warnings")
    if n_fail:
        print("RESULT: PROBLEMS FOUND. Read the FAIL lines above.")
    elif n_skip:
        print("RESULT: no failures, but some checks were skipped. Install the missing packages and run again.")
    else:
        print("RESULT: EVERYTHING WORKS.")
    return 1 if n_fail else 0


def _has_node():
    from shutil import which
    return which("node") is not None


if __name__ == "__main__":
    sys.exit(main())

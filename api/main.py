"""
MuleShield - Part 3c: FastAPI backend

    cd api
    uvicorn main:app --reload        # docs at http://127.0.0.1:8000/docs

Pipeline for every POST /transactions:
    validate -> graph update + detectors (Part 2) -> decision (approve/warn/block)
    -> audit log in SQLite -> alert/case + simulated holds if flagged

Everything is simulated: no real payment is sent, blocked or frozen.
"""
import csv
import io
import json
import os
import sys
import threading
import time
from collections import deque
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "detect"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from features import FeatureEngine  # noqa: E402  (Part 2)
import db  # noqa: E402
import decision  # noqa: E402
import m2_bridge  # noqa: E402  (Member 2's graph service; optional, off unless MULESHIELD_M2 is set)
import middleware  # noqa: E402
from directory import Directory  # noqa: E402

DB_PATH = os.environ.get("MULESHIELD_DB", str(Path(__file__).resolve().parent / "mule_api.db"))
HOLD_RANK = {"normal": 0, "watch": 1, "flagged_for_review": 2, "lien_simulated": 3}
CASE_STATUSES = {"open", "investigating", "closed", "false_positive"}


# ------------------------------------------------------------------ state
SCORER = os.environ.get("MULESHIELD_SCORER", "rules")      # "rules" (Part 2) or "hybrid" (rules + ML, Part 5)


def make_engine():
    if SCORER == "hybrid":
        sys.path.insert(0, str(ROOT / "ml"))
        from hybrid import HybridEngine  # noqa: E402  (needs ml/mule_rf.joblib: run ml/train.py)
        return HybridEngine()
    return FeatureEngine()


def to_event(row):
    ev = {k: row[k] for k in ("txn_id", "sender", "receiver", "amount", "device_id", "ip", "geo", "timestamp")}
    ev["t"] = datetime.fromisoformat(ev["timestamp"])
    return ev


class State:
    def __init__(self):
        self.lock = threading.RLock()
        self.conn = db.connect(DB_PATH)
        self.rebuild_engine()

    def rebuild_engine(self):
        """The graph lives in memory, so after a restart we rebuild it from the saved audit log."""
        self.engine = make_engine()
        self.latest = None
        m2_bridge.reset()
        for r in self.conn.execute("SELECT * FROM transactions ORDER BY timestamp, txn_id"):
            ev = to_event(r)
            self.engine.process(ev)
            m2_bridge.ingest(ev)
            self.latest = ev["t"]


S = State()
VERSION = "0.5"
STARTED = time.time()
app = FastAPI(title="MuleShield API", version=VERSION,
              description="Simulated mule-risk scoring. No real payments, no real freezes.")
DIR = Directory(ROOT / "data")
# innermost first; RequestContext is added last so it wraps everything (even the 401 and 429 replies)
app.add_middleware(middleware.ApiKeyGuard, api_key=os.environ.get("MULESHIELD_API_KEY", ""))
app.add_middleware(middleware.RateLimiter, per_minute=int(os.environ.get("MULESHIELD_RATE_LIMIT", "0") or 0))
app.add_middleware(middleware.RequestContext)


# ---------------------------------------------------------------- models
class TxnIn(BaseModel):
    txn_id: str = Field(min_length=1)
    sender: str = Field(min_length=1)
    receiver: str = Field(min_length=1)
    amount: float = Field(gt=0)
    device_id: str
    ip: str
    geo: str
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def naive(cls, v):                      # engine compares times, so keep them all timezone-free
        return v.replace(tzinfo=None)

    @model_validator(mode="after")
    def different_parties(self):
        if self.sender == self.receiver:
            raise ValueError("sender and receiver must be different accounts")
        return self


class CaseUpdate(BaseModel):
    status: str | None = None
    notes: str | None = None


class ReplayIn(BaseModel):
    path: str = "data/transactions.csv"     # must be inside the project's data/ folder
    limit: int | None = Field(default=None, gt=0)
    replace: bool = False                    # true: clear everything first, so this dataset stands alone


# ------------------------------------------------------------- core logic
def set_hold(account, status, alert_id, now):
    row = S.conn.execute("SELECT status FROM account_status WHERE account=?", (account,)).fetchone()
    if row and HOLD_RANK[row["status"]] >= HOLD_RANK[status]:
        return
    S.conn.execute("INSERT OR REPLACE INTO account_status VALUES (?,?,?,?)", (account, status, alert_id, now))


def case_accounts(ev):
    """The accounts tied to this payment: both parties + anyone sharing their device / IP."""
    g = S.engine.g
    accs = {ev["sender"], ev["receiver"]}
    for acc in (ev["sender"], ev["receiver"]):
        for node in g.infra_of(acc):
            if g.accounts_on(node) >= 3:
                accs.update(g.G.predecessors(node))
    return accs


def upsert_case(ev, res, dec):
    """Attach this flagged payment to an open case that shares an account, or open a new one."""
    now = ev["timestamp"]
    accs = case_accounts(ev)
    open_cases = S.conn.execute("SELECT * FROM alerts WHERE status IN ('open','investigating')").fetchall()
    hits = [c for c in open_cases if accs & set(json.loads(c["accounts"]))]

    reasons, max_score, count = list(res["reasons"]), res["score"], 1
    if not hits:
        cur = S.conn.execute("INSERT INTO alerts (created_at) VALUES (?)", (now,))
        alert_id = cur.lastrowid
    else:
        alert_id = hits[0]["id"]
        reasons = json.loads(hits[0]["reasons"]) + reasons
        max_score = max(max_score, hits[0]["max_score"])
        count += hits[0]["txn_count"]
        for other in hits:
            accs |= set(json.loads(other["accounts"]))
            if other["id"] != alert_id:          # two cases turned out to be one network: merge them
                reasons = json.loads(other["reasons"]) + reasons
                count += other["txn_count"]
                max_score = max(max_score, other["max_score"])
                S.conn.execute("UPDATE alerts SET status='merged' WHERE id=?", (other["id"],))
                S.conn.execute("UPDATE transactions SET alert_id=? WHERE alert_id=?", (alert_id, other["id"]))
                S.conn.execute("UPDATE account_status SET alert_id=? WHERE alert_id=?", (alert_id, other["id"]))
    unique = list(dict.fromkeys(reasons))[-8:]
    S.conn.execute(
        "UPDATE alerts SET severity=?, max_score=?, txn_count=?, accounts=?, reasons=?, updated_at=? WHERE id=?",
        ("high" if max_score > 75 else "medium", max_score, count, json.dumps(sorted(accs)),
         json.dumps(unique), now, alert_id))

    if dec["action"] == "block":
        for acc, status in decision.lien_plan(ev["sender"], ev["receiver"], accs).items():
            set_hold(acc, status, alert_id, now)
    else:
        for acc in (ev["sender"], ev["receiver"]):
            set_hold(acc, "watch", alert_id, now)
    return alert_id


class Duplicate(Exception):
    pass


def process_event(ev, commit=True):
    with S.lock:
        if S.conn.execute("SELECT 1 FROM transactions WHERE txn_id=?", (ev["txn_id"],)).fetchone():
            raise Duplicate(ev["txn_id"])
        late = S.latest is not None and ev["t"] < S.latest
        t0 = time.perf_counter()
        res = S.engine.process(ev)
        dec = decision.decide(res["score"], ev["t"])
        ms = (time.perf_counter() - t0) * 1000
        S.latest = max(ev["t"], S.latest) if S.latest else ev["t"]

        alert_id = upsert_case(ev, res, dec) if res["score"] > 40 else None
        S.conn.execute(
            "INSERT INTO transactions (txn_id,timestamp,sender,receiver,amount,device_id,ip,geo,score,band,action,"
            "cooling_off_until,reasons,features,alert_id,process_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (ev["txn_id"], ev["timestamp"], ev["sender"], ev["receiver"], ev["amount"], ev["device_id"], ev["ip"],
             ev["geo"], res["score"], res["band"], dec["action"], dec["cooling_off_until"],
             json.dumps(res["reasons"]), json.dumps(res["features"]), alert_id, ms))
        m2_bridge.ingest(ev)                       # optional: mirror into Member 2's graph service
        if commit:
            S.conn.commit()
        return {"txn_id": ev["txn_id"], "score": res["score"], "band": res["band"], "action": dec["action"],
                "message": dec["message"], "cooling_off_until": dec["cooling_off_until"],
                "reasons": res["reasons"], "alert_id": alert_id, "late_event": late}


def row_to_txn(r):
    d = dict(r)
    d["reasons"] = json.loads(d["reasons"])
    d["features"] = json.loads(d["features"])
    return d


# -------------------------------------------------------------- endpoints
def audit(action, case_id=None, detail=""):
    """Append one line to the audit trail (who changed what, when). Caller commits."""
    S.conn.execute("INSERT INTO audit_log (at, case_id, action, detail) VALUES (?,?,?,?)",
                   (datetime.now().isoformat(timespec="seconds"), case_id, action, detail))


@app.get("/health")
def health():
    n = S.conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]
    return {"status": "ok", "simulated": True, "scorer": SCORER, "version": VERSION,
            "uptime_s": round(time.time() - STARTED), "transactions": n, "graph_service": m2_bridge.status()}


@app.get("/health/live")
def health_live():
    return {"status": "alive"}


@app.get("/health/ready")
def health_ready():
    try:
        S.conn.execute("SELECT 1").fetchone()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(503, f"database not ready: {exc}")
    return {"status": "ready", "scorer": SCORER}


@app.post("/transactions")
def post_transaction(txn: TxnIn):
    ev = txn.model_dump()
    ev["timestamp"] = txn.timestamp.isoformat()
    ev["t"] = txn.timestamp
    try:
        return process_event(ev)
    except Duplicate:
        raise HTTPException(409, f"txn_id {txn.txn_id} was already processed")


@app.get("/transactions")
def list_transactions(limit: int = 50, action: str | None = None, min_score: int = 0, account: str | None = None,
                      city: str | None = None, min_amount: float = 0, offset: int = 0):
    q, args = "SELECT * FROM transactions WHERE score>=? AND amount>=?", [min_score, min_amount]
    if action:
        q += " AND action=?"
        args.append(action)
    if account:
        q += " AND (sender=? OR receiver=?)"
        args += [account, account]
    if city:
        q += " AND geo=?"
        args.append(city)
    q += " ORDER BY timestamp DESC, txn_id DESC LIMIT ? OFFSET ?"
    args += [min(max(limit, 1), 500), max(offset, 0)]
    return [row_to_txn(r) for r in S.conn.execute(q, args)]


@app.get("/transactions/{txn_id}")
def get_transaction(txn_id: str):
    r = S.conn.execute("SELECT * FROM transactions WHERE txn_id=?", (txn_id,)).fetchone()
    if not r:
        raise HTTPException(404, "unknown txn_id")
    return row_to_txn(r)


def case_row(c):
    d = dict(c)
    d["accounts"] = json.loads(d["accounts"])
    d["reasons"] = json.loads(d["reasons"])
    return d


@app.get("/alerts")
def list_alerts(status: str | None = None):
    q = "SELECT * FROM alerts WHERE status!='merged'" + (" AND status=?" if status else "")
    q += " ORDER BY max_score DESC, id DESC"
    return [case_row(c) for c in S.conn.execute(q, [status] if status else [])]


@app.get("/alerts/{alert_id}")
def get_alert(alert_id: int):
    c = S.conn.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone()
    if not c:
        raise HTTPException(404, "unknown alert")
    d = case_row(c)
    d["transactions"] = [row_to_txn(r) for r in S.conn.execute(
        "SELECT * FROM transactions WHERE alert_id=? ORDER BY timestamp", (alert_id,))]
    d["account_status"] = {r["account"]: r["status"] for r in S.conn.execute(
        "SELECT * FROM account_status WHERE alert_id=?", (alert_id,))}
    return d


@app.patch("/alerts/{alert_id}")
def update_alert(alert_id: int, body: CaseUpdate):
    with S.lock:
        c = S.conn.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone()
        if not c:
            raise HTTPException(404, "unknown alert")
        if body.status is not None:
            if body.status not in CASE_STATUSES:
                raise HTTPException(422, f"status must be one of {sorted(CASE_STATUSES)}")
            S.conn.execute("UPDATE alerts SET status=? WHERE id=?", (body.status, alert_id))
            detail = f"{c['status']} to {body.status}"
            if body.status == "false_positive":          # analyst says it was legit: release the simulated holds
                S.conn.execute("UPDATE account_status SET status='normal' WHERE alert_id=?", (alert_id,))
                detail += "; simulated holds released"
            audit("case_status", alert_id, detail)
        if body.notes is not None:
            S.conn.execute("UPDATE alerts SET notes=? WHERE id=?", (body.notes, alert_id))
            audit("case_note", alert_id, "note saved")
        S.conn.commit()
    return get_alert(alert_id)


@app.get("/accounts")
def list_accounts(status: str | None = None):
    q = "SELECT * FROM account_status WHERE status!='normal'" + (" AND status=?" if status else "")
    return [dict(r) for r in S.conn.execute(q, [status] if status else [])]


@app.get("/stats")
def stats():
    c = S.conn
    actions = {r["action"]: r["n"] for r in c.execute("SELECT action, COUNT(*) n FROM transactions GROUP BY action")}
    ms = sorted(r[0] for r in c.execute("SELECT process_ms FROM transactions"))
    money = {r["action"]: r["a"] for r in c.execute("SELECT action, SUM(amount) a FROM transactions GROUP BY action")}
    money["total"] = sum(v or 0 for v in money.values())
    return {
        "transactions": sum(actions.values()),
        "approved": actions.get("approve", 0), "warned": actions.get("warn", 0), "blocked": actions.get("block", 0),
        "open_cases": c.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('open','investigating')").fetchone()[0],
        "accounts_on_hold": {r["status"]: r["n"] for r in c.execute(
            "SELECT status, COUNT(*) n FROM account_status WHERE status!='normal' GROUP BY status")},
        "amount_total": round(money.get("total", 0) or 0, 2), "amount_blocked": round(money.get("block", 0) or 0, 2),
        "amount_warned": round(money.get("warn", 0) or 0, 2),
        "engine_ms_median": round(ms[len(ms) // 2], 3) if ms else None,
        "engine_ms_p95": round(ms[int(len(ms) * .95)], 3) if ms else None,
        "dataset": ACTIVE["path"],
        "note": "engine time only (in-process); excludes HTTP and database write time",
    }


@app.get("/graph")
def graph(account: str, hops: int = 2, max_nodes: int = 120):
    """Neighbourhood of one account, shaped for a graph view (nodes + edges)."""
    G = S.engine.g.G
    if account not in G:
        raise HTTPException(404, "account not seen yet")
    hops, max_nodes = min(max(hops, 1), 4), min(max_nodes, 300)
    seen, queue = {account: 0}, deque([account])
    while queue:
        n = queue.popleft()
        if seen[n] >= hops or (n != account and G.degree(n) > 80):   # busy hubs (shops) are shown, not expanded
            continue
        for m in set(G.successors(n)) | set(G.predecessors(n)):
            if m not in seen and len(seen) < max_nodes:
                seen[m] = seen[n] + 1
                queue.append(m)

    status = {r["account"]: r["status"] for r in S.conn.execute("SELECT * FROM account_status")}
    nodes = []
    for n in seen:
        kind = G.nodes[n]["kind"]
        node = {"id": n, "kind": kind, "hops": seen[n]}
        if kind == "account":
            r = S.conn.execute("SELECT MAX(score) m FROM transactions WHERE sender=? OR receiver=?", (n, n)).fetchone()
            node.update(hold=status.get(n, "normal"), max_score=r["m"] or 0)
        nodes.append(node)

    agg = {}
    for u, v, d in G.subgraph(seen).edges(data=True):
        key = (u, v, d["rel"])
        e = agg.setdefault(key, {"source": u, "target": v, "rel": d["rel"], "count": 0, "amount": 0.0})
        e["count"] += 1
        e["amount"] += d.get("amount", 0.0)
    return {"center": account, "nodes": nodes, "edges": list(agg.values()), "truncated": len(seen) >= max_nodes}


@app.get("/graph/m2")
def graph_m2(sender: str, receiver: str | None = None, hops: int = 3, window_minutes: float | None = None):
    """Member 2's get_subgraph(sender, receiver, hops): nodes + edges around both accounts.
    Needs the API to be started with MULESHIELD_M2=memory (or neo4j). Shape: graph_service/docs/CONTRACTS.md"""
    try:
        return m2_bridge.subgraph(sender, receiver, hops, window_minutes)
    except RuntimeError as exc:
        raise HTTPException(503, str(exc))


ACTIVE = {"path": None}        # which dataset file the data in the database came from ("mixed" if more than one)


@app.post("/replay")
def replay(body: ReplayIn):
    """Feed the synthetic dataset through the live pipeline (for demos)."""
    p = (ROOT / body.path).resolve()
    if not str(p).startswith(str((ROOT / "data").resolve())) or not p.is_file():
        raise HTTPException(400, "path must be an existing file inside the project's data/ folder")
    with open(p) as f:
        rows = sorted(csv.DictReader(f), key=lambda r: r["timestamp"])
    if body.limit:
        rows = rows[:body.limit]
    rel = str(p.relative_to(ROOT.resolve())).replace("\\", "/")
    if body.replace:
        reset()
    empty = S.conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
    ACTIVE["path"] = rel if empty or ACTIVE["path"] == rel else "mixed"
    done = dup = 0
    for r in rows:
        ev = {k: r[k] for k in ("txn_id", "sender", "receiver", "device_id", "ip", "geo", "timestamp")}
        ev["amount"] = float(r["amount"])
        ev["t"] = datetime.fromisoformat(r["timestamp"])
        try:
            process_event(ev, commit=False)
            done += 1
        except Duplicate:
            dup += 1
    if not body.limit:                              # partial slices are the dashboard's "stream demo": not worth a log line each
        audit("replay", None, f"{done} payments replayed" + (f", {dup} already present" if dup else ""))
    S.conn.commit()
    return {"processed": done, "skipped_duplicates": dup, "stats": stats()}


@app.post("/reset")
def reset():
    with S.lock:
        db.reset(S.conn)
        ACTIVE["path"] = None
        audit("reset", None, "all payments, cases and holds cleared")
        S.conn.commit()
        S.rebuild_engine()
    return {"status": "cleared"}


# ------------------------------------------------- analyst tools (added in v0.4)
def _csv(header, rows, filename):
    def safe(v):                                   # stop spreadsheet formula injection from free text
        return "'" + v if isinstance(v, str) and v[:1] in ("=", "+", "-", "@") else v
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows([[safe(v) for v in r] for r in rows])
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{filename}"'})


@app.get("/stats/timeline")
def timeline(bucket: str = "hour", limit: int = 72):
    """Payments per hour (or day) split by decision, newest `limit` buckets, oldest first."""
    if bucket not in ("hour", "day"):
        raise HTTPException(422, "bucket must be 'hour' or 'day'")
    width = 13 if bucket == "hour" else 10
    by = {}
    for r in S.conn.execute(f"SELECT substr(timestamp,1,{width}) b, action, COUNT(*) n FROM transactions GROUP BY b, action ORDER BY b"):
        by.setdefault(r["b"], {"approved": 0, "warned": 0, "blocked": 0})[{"approve": "approved", "warn": "warned", "block": "blocked"}[r["action"]]] = r["n"]
    keys = sorted(by)[-max(1, min(limit, 500)):]
    return {"bucket": bucket, "points": [{"t": k, **by[k]} for k in keys]}


@app.get("/geo/summary")
def geo_summary(alert_id: int | None = None, account: str | None = None, min_score: int = 41):
    """
    City activity and city-to-city money flows of flagged payments (a city is where the sender's device was).
    With alert_id or account, the flows are only that case's / that account's, and `focus` says which cities they touch.
    """
    c = S.conn
    home = {r["sender"]: r["geo"] for r in c.execute("SELECT sender, geo FROM transactions ORDER BY timestamp")}
    cities = {}
    for r in c.execute("SELECT geo, COUNT(*) n, SUM(score>=?) f, SUM(action='block') b, SUM(action='warn') w FROM transactions GROUP BY geo", (min_score,)):
        cities[r["geo"]] = {"city": r["geo"], "payments": r["n"], "flagged": r["f"] or 0, "blocked": r["b"] or 0, "warned": r["w"] or 0}
    q, args = "SELECT sender, receiver, geo, amount, action FROM transactions WHERE score>=?", [min_score]
    scoped = alert_id is not None or account is not None
    if alert_id is not None:
        q += " AND alert_id=?"
        args.append(alert_id)
    if account is not None:
        q += " AND (sender=? OR receiver=?)"
        args += [account, account]
    flows, touched, n_focus, amount_focus = {}, {}, 0, 0.0
    for r in c.execute(q, args):
        dest = home.get(r["receiver"])
        n_focus += 1
        amount_focus += r["amount"]
        for city in (r["geo"], dest):
            if city:
                touched[city] = touched.get(city, 0) + 1
        if not dest or dest == r["geo"]:
            continue
        f = flows.setdefault((r["geo"], dest), {"from": r["geo"], "to": dest, "count": 0, "amount": 0.0, "blocked": 0})
        f["count"] += 1
        f["amount"] += r["amount"]
        f["blocked"] += r["action"] == "block"
    out = {"cities": sorted(cities.values(), key=lambda x: -x["flagged"]),
           "flows": sorted(flows.values(), key=lambda x: (-x["count"], x["from"], x["to"]))}
    if scoped:
        out["focus"] = {"cities": touched, "payments": n_focus, "amount": round(amount_focus, 2),
                        "label": f"case #{alert_id}" if alert_id is not None else account}
    return out


@app.get("/geo/places")
def geo_places():
    """City coordinates for the map (written by the data generators)."""
    return DIR.places()


@app.get("/datasets")
def datasets():
    """The payment files that can be replayed, with their size."""
    names = {"transactions.csv": ("quick", "Quick demo"), "transactions_large.csv": ("large", "Large dataset")}
    out = []
    for p in sorted((ROOT / "data").glob("transactions*.csv")):
        with open(p, "rb") as f:
            rows = sum(1 for _ in f) - 1
        key, label = names.get(p.name, (p.stem, p.stem.replace("_", " ")))
        out.append({"id": key, "label": label, "path": f"data/{p.name}", "payments": rows})
    return sorted(out, key=lambda d: d["payments"])


@app.get("/directory")
def directory_list(q: str | None = None, status: str | None = None, city: str | None = None, flagged_only: bool = False,
                   sort: str = "risk", limit: int = 25, offset: int = 0):
    """Accounts with identity (name, bank, KYC, age) and risk summary. Searchable, sortable, paged."""
    if sort not in ("risk", "volume", "name", "age", "recent"):
        raise HTTPException(422, "sort must be one of risk, volume, name, age, recent")
    c = S.conn
    holds = {r["account"]: r["status"] for r in c.execute("SELECT account, status FROM account_status")}
    items = []
    for r in c.execute(
            "SELECT acct, COUNT(*) n, MAX(score) max_score, SUM(score>40) flagged, SUM(amount) volume, MAX(timestamp) last_seen FROM ("
            "SELECT sender acct, score, amount, timestamp FROM transactions UNION ALL "
            "SELECT receiver, score, amount, timestamp FROM transactions) GROUP BY acct"):
        ident = DIR.get(r["acct"]) or {}
        items.append({"account": r["acct"], "name": ident.get("name"), "bank": ident.get("bank"), "city": ident.get("city"),
                      "state": ident.get("state"), "kyc_level": ident.get("kyc_level"), "account_age_days": ident.get("account_age_days"),
                      "category": ident.get("category"), "payments": r["n"], "max_score": r["max_score"], "flagged": r["flagged"] or 0,
                      "volume": round(r["volume"], 2), "last_seen": r["last_seen"], "status": holds.get(r["acct"], "normal")})
    if q:
        ql = q.strip().lower()
        items = [i for i in items if ql in i["account"].lower() or ql in (i["name"] or "").lower()]
    if status:
        items = [i for i in items if i["status"] == status]
    if city:
        items = [i for i in items if i["city"] == city]
    if flagged_only:
        items = [i for i in items if i["flagged"] > 0]
    keys = {"risk": lambda i: (-i["max_score"], -i["flagged"], i["account"]), "volume": lambda i: (-i["volume"], i["account"]),
            "name": lambda i: ((i["name"] or "~").lower(), i["account"]), "age": lambda i: (i["account_age_days"] is None, i["account_age_days"] or 0, i["account"]),
            "recent": lambda i: (i["last_seen"] or "", i["account"])}
    items.sort(key=keys[sort], reverse=(sort == "recent"))
    limit = min(max(limit, 1), 200)
    return {"total": len(items), "offset": max(offset, 0), "limit": limit, "items": items[max(offset, 0):max(offset, 0) + limit]}


@app.get("/search")
def search_accounts(q: str, limit: int = 8):
    """Account ids that start with what the analyst has typed (for the search box)."""
    q = q.strip().replace("%", "").replace("_", "")
    if not q:
        return []
    like = q + "%"
    rows = S.conn.execute("SELECT sender a FROM transactions WHERE sender LIKE ? UNION SELECT receiver FROM transactions WHERE receiver LIKE ? ORDER BY 1 LIMIT ?",
                          (like, like, min(max(limit, 1), 25))).fetchall()
    return [r["a"] for r in rows]


@app.get("/accounts/{account}/profile")
def account_profile(account: str):
    """Everything known about one account: volumes, counterparties, devices, cases."""
    c = S.conn

    def side(col, other):
        r = c.execute(f"SELECT COUNT(*) n, COALESCE(SUM(amount),0) amt, COUNT(DISTINCT {other}) peers, MIN(timestamp) first, MAX(timestamp) last "
                      f"FROM transactions WHERE {col}=?", (account,)).fetchone()
        top = [dict(x) for x in c.execute(f"SELECT {other} peer, COUNT(*) n, SUM(amount) amount FROM transactions WHERE {col}=? "
                                          f"GROUP BY {other} ORDER BY amount DESC LIMIT 5", (account,))]
        return {"count": r["n"], "amount": round(r["amt"], 2), "peers": r["peers"], "top": top}, r["first"], r["last"]

    sent, f1, l1 = side("sender", "receiver")
    recv, f2, l2 = side("receiver", "sender")
    if not sent["count"] and not recv["count"]:
        raise HTTPException(404, "account not seen yet")
    firsts = [x for x in (f1, f2) if x]
    lasts = [x for x in (l1, l2) if x]
    one = lambda q, *a: [r[0] for r in c.execute(q, a)]  # noqa: E731
    devices = one("SELECT DISTINCT device_id FROM transactions WHERE sender=?", account)
    ips = one("SELECT DISTINCT ip FROM transactions WHERE sender=?", account)
    cities = one("SELECT DISTINCT geo FROM transactions WHERE sender=?", account)
    sharing = sorted({x for d in devices for x in one("SELECT DISTINCT sender FROM transactions WHERE device_id=? AND sender!=?", d, account)}
                     | {x for i in ips for x in one("SELECT DISTINCT sender FROM transactions WHERE ip=? AND sender!=?", i, account)})
    st = c.execute("SELECT status FROM account_status WHERE account=?", (account,)).fetchone()
    flagged = c.execute("SELECT COUNT(*) FROM transactions WHERE (sender=? OR receiver=?) AND score>40", (account, account)).fetchone()[0]
    top = c.execute("SELECT COALESCE(MAX(score),0) FROM transactions WHERE sender=? OR receiver=?", (account, account)).fetchone()[0]
    return {"account": account, "identity": DIR.get(account), "status": st["status"] if st else "normal", "max_score": top, "flagged_payments": flagged,
            "first_seen": min(firsts), "last_seen": max(lasts), "sent": sent, "received": recv,
            "pass_through": round(sent["amount"] / recv["amount"], 2) if recv["amount"] else None,
            "devices": devices, "ips": ips, "cities": cities, "shares_infra_with": sharing[:12],
            "cases": one("SELECT DISTINCT alert_id FROM transactions WHERE (sender=? OR receiver=?) AND alert_id IS NOT NULL ORDER BY 1", account, account)}


@app.get("/audit")
def audit_trail(limit: int = 100):
    return [dict(r) for r in S.conn.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT ?", (min(max(limit, 1), 1000),))]


@app.get("/export/cases.csv")
def export_cases():
    rows = [(c["id"], c["status"], c["severity"], c["max_score"], c["txn_count"], "; ".join(json.loads(c["accounts"])),
             " | ".join(json.loads(c["reasons"])), c["notes"], c["created_at"], c["updated_at"])
            for c in S.conn.execute("SELECT * FROM alerts WHERE status!='merged' ORDER BY max_score DESC, id")]
    return _csv(["case_id", "status", "severity", "top_score", "payments", "accounts", "reasons", "notes", "opened", "updated"], rows, "muleshield_cases.csv")


@app.get("/export/transactions.csv")
def export_transactions(min_score: int = 0, action: str | None = None):
    q, args = "SELECT * FROM transactions WHERE score>=?", [min_score]
    if action:
        q += " AND action=?"
        args.append(action)
    rows = [(r["txn_id"], r["timestamp"], r["sender"], r["receiver"], r["amount"], r["geo"], r["score"], r["action"],
             " | ".join(json.loads(r["reasons"])), r["alert_id"])
            for r in S.conn.execute(q + " ORDER BY timestamp, txn_id", args)]
    return _csv(["txn_id", "time", "sender", "receiver", "amount_inr", "city", "score", "decision", "reasons", "case_id"], rows, "muleshield_payments.csv")


class HoldIn(BaseModel):
    status: str
    reason: str = Field(default="", max_length=200)


@app.post("/accounts/{account}/hold")
def set_account_hold(account: str, body: HoldIn):
    """An analyst places (or releases) a simulated hold by hand. Logged in the audit trail."""
    if body.status not in HOLD_RANK:
        raise HTTPException(422, f"status must be one of {sorted(HOLD_RANK)}")
    with S.lock:
        if not S.conn.execute("SELECT 1 FROM transactions WHERE sender=? OR receiver=? LIMIT 1", (account, account)).fetchone():
            raise HTTPException(404, "account not seen yet")
        old = S.conn.execute("SELECT status, alert_id FROM account_status WHERE account=?", (account,)).fetchone()
        S.conn.execute("INSERT OR REPLACE INTO account_status VALUES (?,?,?,?)",
                       (account, body.status, old["alert_id"] if old else None, datetime.now().isoformat(timespec="seconds")))
        audit("account_hold", old["alert_id"] if old else None,
              f"{account}: {old['status'] if old else 'normal'} to {body.status}" + (f" ({body.reason})" if body.reason else ""))
        S.conn.commit()
    return {"account": account, "status": body.status}


@app.get("/alerts/{alert_id}/trail")
def case_trail(alert_id: int):
    """Follow the money inside one case: where it came in, who relayed it, where it left."""
    c = S.conn
    case = c.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone()
    if not case:
        raise HTTPException(404, "unknown case")
    txns = c.execute("SELECT sender, receiver, amount, action, timestamp, geo FROM transactions WHERE alert_id=? ORDER BY timestamp", (alert_id,)).fetchall()
    if not txns:
        return {"case_id": alert_id, "payments": 0, "total_moved": 0, "stopped": 0, "held": 0, "duration_s": 0, "hub": None,
                "accounts": [], "edges": [], "cities": []}
    recv, sent, edges, cities = {}, {}, {}, []
    for t in txns:
        sent[t["sender"]] = sent.get(t["sender"], 0) + t["amount"]
        recv[t["receiver"]] = recv.get(t["receiver"], 0) + t["amount"]
        e = edges.setdefault((t["sender"], t["receiver"]), {"from": t["sender"], "to": t["receiver"], "count": 0, "amount": 0.0})
        e["count"] += 1
        e["amount"] += t["amount"]
        if t["geo"] not in cities:
            cities.append(t["geo"])
    accounts = []
    for a in set(sent) | set(recv):
        r_, s_ = recv.get(a, 0), sent.get(a, 0)
        role = "entry" if s_ and not r_ else "exit" if r_ and not s_ else "relay"
        accounts.append({"account": a, "received": round(r_, 2), "sent": round(s_, 2), "role": role, "name": (DIR.get(a) or {}).get("name")})
    accounts.sort(key=lambda x: -(min(x["received"], x["sent"]) or max(x["received"], x["sent"]) / 1000))
    relays = [x for x in accounts if x["role"] == "relay"]
    t0, t1 = datetime.fromisoformat(txns[0]["timestamp"]), datetime.fromisoformat(txns[-1]["timestamp"])
    return {"case_id": alert_id, "payments": len(txns), "total_moved": round(sum(t["amount"] for t in txns), 2),
            "stopped": round(sum(t["amount"] for t in txns if t["action"] == "block"), 2),
            "held": round(sum(t["amount"] for t in txns if t["action"] == "warn"), 2),
            "first_at": txns[0]["timestamp"], "last_at": txns[-1]["timestamp"], "duration_s": int((t1 - t0).total_seconds()),
            "hub": relays[0]["account"] if relays else None, "accounts": accounts,
            "edges": sorted((dict(e, amount=round(e["amount"], 2)) for e in edges.values()), key=lambda e: -e["amount"])[:20],
            "cities": cities, "note": "Built from the flagged payments of this case only."}


@app.get("/feed")
def feed(after: int = 0, limit: int = 30, newest: bool = False):
    """
    Flagged payments for a live ticker. Poll with `after` set to the returned `last` to get only new ones.
    `newest=true` returns the latest `limit` flagged payments instead (oldest first), for the first load.
    """
    limit = min(max(limit, 1), 100)
    if newest:
        rows = S.conn.execute("SELECT rowid AS seq, * FROM transactions WHERE score>40 ORDER BY rowid DESC LIMIT ?", (limit,)).fetchall()[::-1]
    else:
        rows = S.conn.execute("SELECT rowid AS seq, * FROM transactions WHERE rowid>? AND score>40 ORDER BY rowid LIMIT ?",
                              (max(after, 0), limit)).fetchall()
    last = S.conn.execute("SELECT COALESCE(MAX(rowid),0) FROM transactions").fetchone()[0]
    return {"last": last, "items": [row_to_txn(r) for r in rows]}


class BatchIn(BaseModel):
    transactions: list[dict] = Field(max_length=500)


@app.post("/transactions/batch")
def post_batch(body: BatchIn):
    """Score up to 500 payments in one call. Bad rows are reported, not fatal; repeats are skipped."""
    results, ok, dup, bad = [], 0, 0, 0
    for i, raw in enumerate(body.transactions):
        try:
            txn = TxnIn.model_validate(raw)
        except ValidationError as exc:
            bad += 1
            err = exc.errors()[0]
            results.append({"index": i, "status": "invalid", "error": f"{'.'.join(str(x) for x in err['loc'])}: {err['msg']}"})
            continue
        ev = txn.model_dump()
        ev["timestamp"] = txn.timestamp.isoformat()
        ev["t"] = txn.timestamp
        try:
            res = process_event(ev, commit=False)
            ok += 1
            results.append({"index": i, "status": "processed", "txn_id": res["txn_id"], "score": res["score"], "action": res["action"]})
        except Duplicate:
            dup += 1
            results.append({"index": i, "status": "duplicate", "txn_id": txn.txn_id})
    S.conn.commit()
    return {"processed": ok, "duplicates": dup, "invalid": bad, "results": results}


@app.get("/rules")
def rules():
    """The detectors and thresholds in plain words, read from the live configuration."""
    import features as f
    return {
        "bands": [{"name": "approve", "from": 0, "to": 40, "meaning": "Payment goes through."},
                  {"name": "warn", "from": 41, "to": 75, "meaning": f"Held for a {decision.COOLING_OFF_MIN}-minute cooling-off and the sender is warned."},
                  {"name": "block", "from": 76, "to": 100, "meaning": "Declined (simulated) and the accounts get a simulated lien."}],
        "detectors": [
            {"id": "fan_velocity", "name": "Many-to-one and one-to-many",
             "what": "An account that collects from, or pays out to, many different accounts within minutes and passes most of it on.",
             "thresholds": {"window_seconds": f.FAN_WINDOW_S, "min_accounts": f.FAN_MIN_ACCOUNTS, "min_pass_through": f.PASS_THROUGH_MIN}},
            {"id": "shared_infra", "name": "Shared device or IP address",
             "what": "Several accounts operated from the same phone or network. Two is a family; three or more is suspicious.",
             "thresholds": {"min_accounts": f.SHARED_MIN_ACCOUNTS}},
            {"id": "cycle", "name": "Circular payments", "what": "Money that travels in a loop and returns to where it started.", "thresholds": {}},
            {"id": "dormancy", "name": "Dormant account wakes up",
             "what": "A long-silent account suddenly receives a large amount and forwards it.",
             "thresholds": {"inactive_days": f.DORMANT_DAYS, "min_amount": f.DORMANT_MIN_AMOUNT, "watch_seconds": f.REACTIVATED_WATCH_S}}],
        "exemption": {"name": "Established merchant",
                      "what": "Shops that took many small payments and almost never send money out are not flagged for having many payers.",
                      "thresholds": {"min_payments": f.MERCHANT_MIN_PAYMENTS, "max_median_payment": f.MERCHANT_MAX_MEDIAN}},
        "scorer": SCORER,
    }


@app.get("/metrics")
def metrics():
    c = S.conn
    gauges = {
        "payments": [({"action": r["action"]}, r["n"]) for r in c.execute("SELECT action, COUNT(*) n FROM transactions GROUP BY action")],
        "cases_open": [({}, c.execute("SELECT COUNT(*) FROM alerts WHERE status IN ('open','investigating')").fetchone()[0])],
        "accounts_on_hold": [({"status": r["status"]}, r["n"]) for r in c.execute("SELECT status, COUNT(*) n FROM account_status WHERE status!='normal' GROUP BY status")],
    }
    return Response(middleware.prometheus_text(gauges), media_type="text/plain; version=0.0.4")


# ------------------------------------------------------------- dashboard (Part 4)
@app.get("/", include_in_schema=False)
def home():
    return RedirectResponse("/dashboard/")


if (ROOT / "dashboard").is_dir():
    app.mount("/dashboard", StaticFiles(directory=str(ROOT / "dashboard"), html=True), name="dashboard")

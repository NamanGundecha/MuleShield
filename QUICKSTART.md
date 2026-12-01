# MuleShield: how to run everything

Needs **Python 3.10 or newer** (check with `python --version`) and a browser. No Docker, no database server.

## 1. One-time setup
```bash
cd muleshield
pip install -r requirements.txt
```
(If `pip` is not found, use `python -m pip install -r requirements.txt`.)

## 2. Start the app (this is all you need for the demo)
```bash
cd api
python -m uvicorn main:app
```
Open **http://127.0.0.1:8000** in your browser, then click **Load demo data** (top right).
You will see the numbers fill in, 5 cases appear, and a network graph. Click a case, then click rows in the payments table.
Stop the app with `Ctrl+C`.

## 3. Turn on the ML model as well (optional)
Stop the app, then start it again with the hybrid scorer. Click **Reset**, then **Load demo data** again to re-score.
- Mac / Linux: `MULESHIELD_SCORER=hybrid python -m uvicorn main:app`
- Windows PowerShell: `$env:MULESHIELD_SCORER="hybrid"; python -m uvicorn main:app`
- Windows cmd: `set MULESHIELD_SCORER=hybrid` then `python -m uvicorn main:app`

## 4. Run the pieces on their own (to show each team member's part)
| Part | Command (run from inside `muleshield/`) | What you get |
|---|---|---|
| 1 Data generator | `cd data_gen && python generator.py --seed 42 --out ../data` | `data/transactions.csv`, `accounts.csv` |
| 2 Detectors | `cd detect && python run_part2.py` | scored CSV + precision/recall report |
| 3 API | `cd api && python -m uvicorn main:app` then open `/docs` | try each endpoint in the browser |
| 3 API tests | `cd api && python -m pytest -q` | 8 passing tests |
| 4 Dashboard | opens with the API at `/` | the dashboard |
| 5 ML | `cd ml && python train.py` | comparison tables, saves the model |

## 5. Live demo script (3 minutes)
1. Open the dashboard. Say: "Everything here is synthetic, nothing real."
2. Click **Load demo data**. Point at the tiles: 5,198 payments, a handful blocked.
3. Click **Case #1**. Show the graph: one hub fanning out to many accounts. Read the "Why it was flagged" sentence.
4. Click **Case #4** (circular): show the loop in the graph.
5. In the Payments table, click a warned row: show "Why this score" and the signals.
6. Click **False positive** on a case to show an investigator releasing the simulated hold.
7. Say the limits out loud: synthetic data, rules-based first, ML is a baseline, no real bank connection.

## If something goes wrong
| Problem | Fix |
|---|---|
| `No module named ...` | run step 1 again |
| `SyntaxError` near `str | None` | your Python is older than 3.10 |
| Page says "Can't reach the API" | the `uvicorn` window is not running |
| Port 8000 already in use | add `--port 8001` and open that address |
| Hybrid mode crashes at start | run `cd ml && python train.py` once |

---

## Added in the combined project

**Signing in:** the console opens on a cover page. Demo access is `analyst` and `muleshield`.

**Check everything with one command**

    pip install -r requirements.txt
    python verify.py          # full check; use --quick for a 10-second version

It prints PASS / FAIL / SKIP per check (SKIP = a package is missing, never counted as a pass) and ends with `RESULT: EVERYTHING WORKS` when all is well.

**Member 2 graph layer (optional, off by default)**

    MULESHIELD_M2=memory uvicorn main:app --port 8000     # run inside api/
    curl "localhost:8000/graph/m2?sender=mule0083@upi&hops=2"
    curl localhost:8000/health                            # shows graph_service counts

`MULESHIELD_M2=neo4j` uses real Neo4j (start it first: `cd graph_service && docker compose up -d neo4j`). Scoring is identical whether it is on or off. Note: `/graph/m2` without `window_minutes` returns the whole history, and the demo data is old, so do not pass a recent window.
`graph_service/` has its own README (Kafka consumer, Neo4j schema, tests). It also has its own API on port 8000, so do not run both without `--port`.

## Put it online (free)
1. Upload this folder to a new GitHub repository.
2. On https://render.com choose New > Blueprint (or Web Service > Docker), connect the repo, deploy.
3. Open the URL Render gives you. It shows the dashboard; press Replay to run the demo.
Free hosting sleeps when idle, so open the link a minute before presenting.

## Larger dataset (v0.5)

The console opens with the large dataset selected. Press **Load data** to score about 28,000 payments (a few seconds locally; allow longer on a free Render instance). To rebuild the files: `python data_gen/large.py`. On Render, push to GitHub and redeploy; the data files are part of the repo.

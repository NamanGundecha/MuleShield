# MuleShield: UPI money-mule detection (combined project)

| Part | Folder | What it does |
|---|---|---|
| 1 | data_gen/ | synthetic UPI transactions with hidden mule rings |
| 2 | detect/ | graph detectors: fan-in/out, shared device/IP, cycles, dormant wake-up |
| 3 | api/ | FastAPI + SQLite, approve / warn / block, cases, simulated liens |
| 4 | dashboard/ | live Cytoscape.js graph and alerts |
| 5 | ml/ | RandomForest + hybrid scorer (`MULESHIELD_SCORER=hybrid`) |
| Member 2 | graph_service/ + api/m2_bridge.py | Kafka to Neo4j graph store, `get_subgraph`, TTL, dead-letter queue |

Run: see QUICKSTART.md. Check: `python verify.py`. Original per-part READMEs: docs/team_readmes/.

Everything about blocking and liens is simulated; no real bank is contacted.

## What the console does (v0.4)

- **Cover page and sign-in.** Demo access: `analyst` / `muleshield`. This is a demo gate only; it does not protect real data.
- **Network** view with a map-style background. Flagged money flows animate along the edges of the open case.
- **Map** view: flagged payments between Indian cities (a city is where the sender's device was).
- **Payments**, **Activity** (payments and flagged payments per hour or day) and **Audit log** tabs.
- **Account profiles**: volumes, biggest counterparties, devices, accounts sharing a device or IP.
- Case tools: filter by risk, start investigating, close, mark as not fraud (releases holds), notes, printable report.
- **Export** cases or payments as CSV. **Stream demo** replays the data like a live feed. Press `?` for help and shortcuts.

## API additions (v0.4)

| Endpoint | Returns |
|---|---|
| `GET /stats/timeline?bucket=hour\|day` | payments per bucket, split approved / warned / blocked |
| `GET /geo/summary[?alert_id=N]` | per-city counts and city-to-city flagged flows |
| `GET /accounts/{id}/profile` | one account's volumes, counterparties, devices, cases |
| `GET /search?q=mule00` | account ids that start with the text |
| `GET /audit` | who changed which case, and when |
| `GET /export/cases.csv`, `GET /export/transactions.csv` | CSV downloads (formula characters are neutralised) |

Tests: `cd api && python -m pytest -q` (the team's `test_api.py`, plus `test_m2_bridge.py` and `test_extras.py`).

## v0.5: bigger data, a proper map, and a stronger backend

**Data.** `python data_gen/large.py` writes `data/transactions_large.csv` (about 28,000 payments over 14 days), `data/accounts_large.csv` and `data/places.json`. It has about 1,900 accounts with realistic UPI IDs (`ananya.rao@okhdfcbank`, `9876543210@ybl`, shop IDs), names, banks, KYC level and account age across 36 cities, plus 13 planted mule rings and several innocent look-alikes (a student hostel on one IP, gift collections) that the detectors must leave alone. Replaying it gives 27,840 approved, 95 warned, 37 blocked and 17 cases (13 real, 4 look-alikes), in about 1.4 s. The original small files are untouched.

**Console.** Six tabs (Network, Map, Payments, Accounts, Activity, Audit log; keys 1 to 6), a dataset selector, rupee totals stopped and held, a live strip of the latest flagged payments, an accounts directory (search, filter, sort, page), an identity card and manual hold buttons on every account, and a money trail on every case (entry, relay and exit accounts, how much was stopped).

**Map.** A dot-matrix India with a graticule, glowing routes with moving particles, hotspot bubbles that pulse when a payment was blocked, collision-checked labels and tooltips. By default it follows what you open: a case, an account or a payment shows only its own routes. The *Everything* switch shows all flagged activity.

**Backend.** New endpoints: `/datasets`, `/directory`, `/geo/places`, `POST /accounts/{id}/hold`, `/alerts/{id}/trail`, `/feed`, `POST /transactions/batch`, `/rules`, `/metrics` (Prometheus), `/health/live`, `/health/ready`. `/stats` now includes rupee totals; `/transactions` filters by city, minimum amount and offset; `/geo/summary` accepts `account=`. Middleware adds request IDs, response-time and security headers, an optional write rate limit (`MULESHIELD_RATE_LIMIT`, per minute) and an optional write key (`MULESHIELD_API_KEY`, sent as `x-api-key`; the console asks for it on a 401).

The directory exposes only what a bank record would show. The labels in the data files (`is_mule`, scenario) are never returned by the API.

Tests: `cd api && python -m pytest -q` now also runs `test_analyst.py` (18 tests).

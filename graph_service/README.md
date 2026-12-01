# MuleShield: Member 2 (Streaming and Graph Infrastructure)

Everything Member 2 owns in the team plan: **Kafka + Zookeeper + Neo4j in Docker, the graph schema, the
Kafka consumer with idempotent upserts, the TTL/time-window strategy, the `get_subgraph(sender, receiver, hops=3)` API,
and the latency profile.**

| Deliverable in the work-division doc | Where it is here |
|---|---|
| Docker setup | `docker-compose.yml`, `Dockerfile`, `.env.example` |
| Graph schema (Account, Device, IP, UPI ID; TRANSACTED, LOGGED_IN) | `cypher/schema.cypher`, `docs/GRAPH_SCHEMA.md` |
| Indexes + time-window/TTL strategy | `cypher/schema.cypher`, `src/m2/ttl.py`, `store.expire()` |
| Kafka consumer + upsert logic | `src/m2/kafka_consumer.py`, `src/m2/pipeline.py`, `src/m2/neo4j_store.py` |
| `get_subgraph(sender, receiver, hops=3)` API | `src/m2/store_base.py` (logic), `src/m2/api.py` (HTTP) |
| Latency profile | `scripts/profile_latency.py` → `results/latency_*.md` |
| Offline files for M3/M4 (they work offline first) | `scripts/export_subgraphs.py`, `src/m2/export.py` |
| Contract docs (frozen schemas) | `schemas/*.json`, `docs/CONTRACTS.md` |

Start here: **`docs/PLAN.md`** (your week-by-week checklist and what to say in the report).

---

## 1. Quick start without Docker (2 minutes, day 1)

The in-memory backend has the same behaviour as Neo4j, so M3/M4/M5 can start immediately.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

make test        # unit tests (no Docker needed)
make api-dev     # API on http://localhost:8000/docs with the sample data preloaded
curl "localhost:8000/subgraph?sender=victim_01&receiver=mule_01&hops=2&window_minutes=60"
```

## 2. Full stack (Kafka + Neo4j)

```bash
cp .env.example .env            # optional; every value has a default
make up                         # Zookeeper, Kafka (topics created), Neo4j
make schema                     # constraints + indexes   (Neo4j browser: http://localhost:7474, neo4j / muleshield123)
make check-neo4j                # DAY-1 DIAGNOSTIC: validates every Cypher statement + a write/read/expire round trip
make consume-file               # sample data straight into Neo4j, no Kafka involved: quickest sanity check

# real pipeline: Kafka -> consumer -> Neo4j -> API
docker compose --profile app up -d --build      # schema-init, ingest consumer (+TTL worker), API on :8000
make produce-sample             # pushes data/sample_events.jsonl (+ M1's real producer later) into Kafka
python scripts/smoke_test.py    # end-to-end assertions incl. dead-letter check
docker compose --profile ui up -d               # optional Kafka UI on http://localhost:8080
make down                       # stop     |  make reset  # stop and delete all data
```

Host ports: Kafka `9092` · Neo4j browser `7474` · bolt `7687` · API `8000` · Kafka UI `8080`.
Inside Docker use `kafka:29092` and `bolt://neo4j:7687` (the compose file already does).

## 3. The API

Docs and a try-it-out UI: `http://localhost:8000/docs`.

| Endpoint | Purpose |
|---|---|
| `GET /subgraph?sender=&receiver=&hops=3&window_minutes=&max_nodes=` | **The** interface: nodes + edges around both accounts |
| `GET /subgraph/cytoscape?...` | Same data shaped as Cytoscape.js `elements` for M5's dashboard |
| `GET /accounts/{id}` | One account's properties (first/last seen, counts, wake-up facts) |
| `POST /events` | Dev helper: push up to 1000 events straight into the graph (bypasses Kafka) |
| `GET /stats`, `GET /health` | Counts per node/edge type, watermark, liveness |
| `POST /admin/expire` | Run the TTL pass now |

**Always pass `window_minutes`** in the scoring path (e.g. 60). Windowed 3-hop queries were over 100x faster than
unwindowed ones in the in-memory smoke profile (see `docs/example_latency_report_memory.md`), and the detectors only care about recent activity.
The service also guards itself: `hops ≤ 3`, `max_nodes ≤ 1000`, at most 200 edges per node; if a limit is hit,
`meta.truncated` / `meta.capped_nodes` tell the caller.

In-process alternative (no HTTP) for M3/M4:

```python
from m2.factory import create_store
store = create_store()                         # M2_BACKEND=memory|neo4j
sg = store.get_subgraph("acc_1", "acc_2", hops=3, window_minutes=60)
```

## 4. Layout

```
docker-compose.yml  Dockerfile  Makefile  .env.example  requirements.txt  pytest.ini
cypher/schema.cypher        constraints + indexes (idempotent)
schemas/                    frozen JSON Schemas: txn_event (input), subgraph (output)
src/m2/
  models.py                 TxnEvent (validation) + subgraph response models + Cytoscape converter
  pipeline.py               validate -> upsert -> dead-letter; file readers (jsonl/json/csv/parquet)
  kafka_consumer.py         Kafka -> pipeline, commit-after-write (at-least-once), DLQ
  kafka_producer.py         replay a file into Kafka (test stand-in for M1's producer)
  store_base.py             GraphStore interface + the get_subgraph traversal (shared by both backends)
  neo4j_store.py            Cypher implementation       memory_store.py   in-memory twin (tests, no Docker)
  ttl.py                    background expiry worker    export.py         offline subgraph export + NetworkX
  api.py                    FastAPI app                 config.py         environment settings
scripts/                    init_schema, run_consumer, produce_events, validate_events, export_subgraphs,
                            profile_latency, smoke_test, make_sample_events, export_schemas
tests/                      92 tests (contract suite runs on memory, and on Neo4j with M2_TEST_NEO4J=1)
data/sample_events.jsonl    105 events with one example of every attack pattern (not M1's data)
docs/                       GRAPH_SCHEMA.md · CONTRACTS.md · PLAN.md · example_latency_report_memory.md
```

## 5. Commands

| Command | What it does |
|---|---|
| `make test` | all unit tests |
| `make check-neo4j` | **run first on Neo4j**: EXPLAINs every query, then a tiny write/read/expire round trip, PASS/FAIL per step |
| `M2_TEST_NEO4J=1 NEO4J_URI=bolt://localhost:7687 pytest` | same contract tests against **real Neo4j** (wipes that database) |
| `python scripts/validate_events.py FILE` | check M1's file against the event contract (use for the Week-1 sync) |
| `python scripts/export_subgraphs.py FILE --out results/subgraphs.jsonl` | per-transaction subgraphs for M3/M4, no future leakage, no Docker |
| `make profile` / `make profile-neo4j` | latency profile (memory smoke / **the numbers you report**) |
| `make schemas` | regenerate `schemas/*.json` after a model change (a test fails if you forget) |

## 6. What has and has not been verified

Be precise about this in your report (the project brief has an explicit *evidence rule*).

**Verified (ran here):** 92 unit tests pass on the in-memory backend (stable across repeated runs and from a clean copy),
covering event validation including malformed/poison input, idempotent upserts, hop/window/cap behaviour, TTL, dormancy
facts, all six sample attack patterns, offline export without future leakage, JSON-schema conformance, and the Kafka
consumer's commit-after-write, dead-letter and failed-dead-letter behaviour (against a fake Kafka client).
`docker-compose.yml` parses (`docker compose config`). The in-memory profiler runs.

**Independently desk-reviewed:** a separate reviewer (no access to my reasoning) checked every Cypher statement, the driver
calls, the Kafka client usage, FastAPI/pydantic usage and the compose/Docker setup against the official documentation, and
walked every contract test against the Cypher. It found no syntax errors and predicted no contract-test failures on Neo4j.
It did find 10 robustness issues (e.g. a `1e999` timestamp could crash the consumer in a restart loop); all are fixed and
covered by tests. This is a review, **not** an execution: it does not replace the steps below.

**Not run here (no Docker daemon, no Neo4j/Kafka/FastAPI packages in the build environment) — run these on your machine first:**
1. `make test` with the real dependencies installed: this also runs `tests/test_api.py` (FastAPI) and the Parquet test.
1b. `make check-neo4j` (needs `make up` first): pinpoints any Cypher problem by statement name.
2. `M2_TEST_NEO4J=1 pytest` against a live Neo4j: **this is the check for the Cypher in `neo4j_store.py`**. The same
   contract tests that pass on memory must pass on Neo4j. If one fails, the Cypher has a bug; fix the Cypher, not the test.
3. `docker compose --profile app up -d --build` then `python scripts/smoke_test.py` for the full Kafka → Neo4j → API path.
4. `make profile-neo4j`: the only latency numbers you should publish.

## 7. Known limitations (say these out loud in the report)

- **Arrival order.** `last_seen`/`first_seen` are safe under late events, but `prev_seen` and the wake-up facts assume
  roughly time-ordered arrival per account. Topics are keyed by sender, yet an account's *receiver-side* events come
  from other partitions, so under heavy parallel replay a wake-up can occasionally be missed or attributed late.
  Within a batch the pipeline sorts by timestamp. For a strict guarantee, create the topic with 1 partition.
- **Time-window clock.** Default `M2_TTL_CLOCK=event` measures age against the newest event timestamp, which is right
  for replayed/synthetic data. A production system would use the wall clock (`wall`).
- **Hub cost.** A device shared by thousands of accounts makes a hop very wide. The caps (`max_nodes`, `max_edges_per_node`)
  bound the cost but then the subgraph is a *sample* (most recent edges), flagged by `meta.truncated`.
- **No auth, single node.** Prototype service for the demo; Neo4j Community, one broker, one consumer.
- **Labels are ignored on purpose.** M1's `label` columns never enter the graph (the model would train on leaked answers).

## 8. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `make check-neo4j` says login rejected | The Neo4j password is fixed when its data volume is first created. After changing `NEO4J_PASSWORD`, run `make reset`. |
| `make check-neo4j` says cannot reach Neo4j | Neo4j needs ~30-60 s on first start. `docker compose ps` should show `healthy`; `make logs` for details. |
| A step in `check-neo4j` prints `FAIL EXPLAIN <name>` | Syntax/semantic error in that one query (`Q_<NAME>` in `src/m2/neo4j_store.py`): the message is Neo4j's own. |
| Consumer exits with "dead-letter delivery failed" | The `txn.dlq` topic is missing or Kafka is down. It exits on purpose (nothing is lost; it re-reads after restart). `docker compose up kafka-init` recreates topics. |
| Many messages in `txn.dlq` | Contract mismatch with M1. Read the `error` header in Kafka UI (`--profile ui`) and run `scripts/validate_events.py` on their file. |
| API container up but `/subgraph` returns empty nodes | Graph is empty: `make consume-file` or replay events. Unknown accounts return `known:false`, not an error. |
| Demo day and Neo4j or Kafka misbehaves | Fallback: `M2_BACKEND=memory python -m uvicorn m2.api:app` (or `make api-dev`) serves the same API from memory with the sample data, same JSON. |

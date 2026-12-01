# Member 2 plan: your five weeks, mapped to the team timeline

Role: **Streaming and Graph Infrastructure Engineer.** Others depend on you for: events ingested (M3, M4 later),
`get_subgraph` (M3, M4, M5), and "the full stack running in Docker" (M5). You depend on M1 for the event schema (one
sync in Week 1) and for realistic data volume when load-testing.

Because the code already exists in this repo, your job is mostly **verify on real Neo4j/Kafka, sync with M1, tune, measure, document.**

## Week 1: Docker, graph schema (team timeline: "Docker, graph schema")

| Day | Do | Done when |
|---|---|---|
| 1 | `pip install -r requirements.txt`, `make test`, `make api-dev`. **Tell M3/M4/M5 the in-memory API is live** (`docs/CONTRACTS.md`) so nobody waits on you | 0 failed, 0 skipped (real deps also enable the API and Parquet tests) |
| 1 | `make up`, `make schema`, `make consume-file`; open http://localhost:7474 and run the queries in `docs/GRAPH_SCHEMA.md` | the fan-out, shared-device and wake-up queries return results |
| 1 | `make check-neo4j`: pinpoints any Cypher problem by statement name | all PASS |
| 1-2 | `M2_TEST_NEO4J=1 NEO4J_URI=bolt://localhost:7687 pytest`. **First time the Cypher runs for real.** Fix Cypher until every contract test passes on Neo4j | no failures on both backends |
| 2 | `docker compose --profile app up -d --build`, `python scripts/smoke_test.py` | `ALL CHECKS PASSED` |
| 2-3 | **One-time sync with M1** (the 5 questions in `docs/CONTRACTS.md`); run `scripts/validate_events.py` on M1's sample | 0 rejected rows, questions answered in writing |
| 3-5 | **Freeze contracts**: share `schemas/*.json`; agree "nobody changes without telling everyone" | everyone acknowledged |
| 5 | Cross-review with M1 (event schema <-> producer) | mismatches listed and fixed |

## Week 2: Ingestion and graph live

- Ingest M1's **full** dataset: `python scripts/run_consumer.py --source file --file <M1 file>` (fast, no Kafka), then replay through Kafka with M1's producer at several speeds.
- Watch for DLQ traffic: `docker compose --profile ui up -d` → Kafka UI → `txn.dlq`; every DLQ message is a contract bug on M1's side or yours.
- Check TTL behaviour on the real data: graph size over time (`GET /stats`), no unbounded growth.
- Share `scripts/export_subgraphs.py` output with M3 (offline features) and M4 (baseline GraphSAGE training).

## Week 3: `get_subgraph` API and latency tuning

- `make profile-neo4j` (add `--clear` on a fresh DB). Record p50/p95/p99 for hops 1/2/3, with and without windows, plus the hub stress case.
- If p95 for 3 hops is too slow, in order: always pass `window_minutes`; lower `M2_MAX_EDGES_PER_NODE` / `M2_MAX_NODES`; check query plans with `PROFILE` in the browser; raise Neo4j page cache in `docker-compose.yml`.
- **Agree the latency budget with M4/M5.** The brief gives targets for ingestion (<10 ms) and scoring (<50 ms) but none for graph retrieval; the profiler's 20 ms p95 is only a proposal. Graph retrieval comes out of M4's 50 ms.
- M3 swaps offline graphs for live `get_subgraph()`: sit with them, since it is the integration point (same JSON, so `features.py` should not change).

## Week 4: Latency profiling and integration

- Re-run the profile after any tuning; keep the files in `results/` (rename the best/final ones into `docs/` before they are git-ignored).
- Support M5's full integration: stack up with one command, API on :8000, `POST /events` for demo injection.
- Measure the **end-to-end ingest delay** (producer -> visible in graph) with the smoke test and Kafka UI timestamps; report it separately from the ingestion microbenchmark.

## Week 5: Hardening and documentation

- `make reset && docker compose --profile app up -d --build && python scripts/smoke_test.py` from a clean clone, on a second machine.
- Hand M5 the final README section for "how to run the stack" and your latency numbers for the final report.
- Rehearse the demo: bring the stack up, replay a mule scenario at `--speed 1`, show the graph in Neo4j Browser.

## What to write in the final report (M2's section)

1. **Architecture**: event → Kafka (`txn.events`, DLQ) → consumer (validate, batch, idempotent upsert, commit-after-write) → Neo4j → `get_subgraph` API. Diagram from the five-stage flow in the brief.
2. **Graph model**: node/edge tables from `docs/GRAPH_SCHEMA.md`; why shared devices are 2-hop paths; why Accounts outlive their edges (dormancy).
3. **Design decisions** with the reason: idempotent upserts (at-least-once delivery), event-time TTL (replayed data), per-node edge caps (hub safety), labels never enter the graph (no leakage), windowed queries.
4. **Measured results**: only numbers from `make profile-neo4j` with the hardware and data stated. Use this wording discipline from the brief's *evidence rule*:

| You may say | You may **not** say |
|---|---|
| "On <machine>, p95 3-hop `get_subgraph` was X ms over N synthetic events" | "The system achieves sub-10 ms ingestion" (target, not a result) |
| "Ingest microbenchmark: Y events/s, Z ms amortised per event, excluding Kafka" | "Real-time at UPI scale" (one container, synthetic data) |
| "The in-memory smoke profile is not database performance" | Numbers from `--backend memory` as Neo4j numbers |

5. **Limitations**: copy the list at the end of the README.

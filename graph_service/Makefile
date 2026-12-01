PY ?= python3
export PYTHONPATH := src

.PHONY: help check-neo4j up down reset logs schema sample consume-file consume produce-sample api api-dev test profile profile-neo4j schemas

help:
	@echo "make up              start Kafka, Zookeeper, Neo4j"
	@echo "make check-neo4j     day-1 diagnostic: validates every Cypher query + a write/read/expire round trip"
	@echo "make schema          create Neo4j constraints + indexes"
	@echo "make sample          (re)generate data/sample_events.jsonl"
	@echo "make consume-file    load sample events into Neo4j (no Kafka needed)"
	@echo "make produce-sample  push sample events into Kafka"
	@echo "make consume         run Kafka -> Neo4j consumer (with TTL worker)"
	@echo "make api             run get_subgraph API on :8000 (Neo4j)"
	@echo "make api-dev         run API on :8000 with in-memory graph + sample data (no Docker)"
	@echo "make test            run unit tests"
	@echo "make profile         latency profile on the in-memory backend (smoke test)"
	@echo "make profile-neo4j   latency profile on Neo4j (the numbers to report)"
	@echo "make schemas         regenerate schemas/*.json from the pydantic models"
	@echo "make down | reset    stop stack | stop and delete all volumes"

up:
	docker compose up -d
	@echo "Neo4j browser: http://localhost:7474   (neo4j / $${NEO4J_PASSWORD:-muleshield123})"

down:
	docker compose down

reset:
	docker compose down -v

logs:
	docker compose logs -f --tail=100

check-neo4j:
	$(PY) scripts/check_neo4j.py

schema:
	$(PY) scripts/init_schema.py

sample:
	$(PY) scripts/make_sample_events.py

consume-file:
	$(PY) scripts/run_consumer.py --source file --file data/sample_events.jsonl

produce-sample:
	$(PY) scripts/produce_events.py --file data/sample_events.jsonl --speed 0

consume:
	$(PY) scripts/run_consumer.py --source kafka --ttl

api:
	$(PY) -m uvicorn m2.api:app --host 0.0.0.0 --port 8000

api-dev:
	M2_BACKEND=memory M2_PRELOAD_FILE=data/sample_events.jsonl $(PY) -m uvicorn m2.api:app --host 0.0.0.0 --port 8000

test:
	$(PY) -m pytest -q

profile:
	$(PY) scripts/profile_latency.py --backend memory --events 20000 --queries 500

profile-neo4j:
	$(PY) scripts/profile_latency.py --backend neo4j --events 50000 --queries 1000

schemas:
	$(PY) scripts/export_schemas.py

"""Runtime settings, read from environment variables (see .env.example)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # backend
    backend: str = "neo4j"  # "neo4j" | "memory"

    # neo4j
    neo4j_uri: str = "bolt://localhost:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: str = "muleshield123"
    neo4j_database: str = "neo4j"

    # kafka
    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "txn.events"
    kafka_dlq_topic: str = "txn.dlq"
    kafka_group_id: str = "muleshield-graph-ingest"
    batch_size: int = 200

    # time window / TTL
    ttl_clock: str = "event"  # "event" (newest event ts) | "wall" (real clock)
    edge_ttl_hours: float = 24.0
    account_ttl_days: float = 90.0
    dormancy_gap_days: float = 7.0  # inactivity gaps >= this are recorded as wake-ups on the account
    ttl_interval_sec: float = 60.0

    # get_subgraph guard rails
    max_hops: int = 3
    max_nodes: int = 1000
    max_edges_per_node: int = 200

    # optional: preload file into the memory backend at API start
    preload_file: str = field(default="")

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            backend=_env("M2_BACKEND", "neo4j").lower(),
            neo4j_uri=_env("NEO4J_URI", "bolt://localhost:7687"),
            neo4j_user=_env("NEO4J_USER", "neo4j"),
            neo4j_password=_env("NEO4J_PASSWORD", "muleshield123"),
            neo4j_database=_env("NEO4J_DATABASE", "neo4j"),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_topic=_env("KAFKA_TOPIC", "txn.events"),
            kafka_dlq_topic=_env("KAFKA_DLQ_TOPIC", "txn.dlq"),
            kafka_group_id=_env("KAFKA_GROUP_ID", "muleshield-graph-ingest"),
            batch_size=int(_env("M2_BATCH_SIZE", "200")),
            ttl_clock=_env("M2_TTL_CLOCK", "event").lower(),
            edge_ttl_hours=float(_env("M2_EDGE_TTL_HOURS", "24")),
            account_ttl_days=float(_env("M2_ACCOUNT_TTL_DAYS", "90")),
            dormancy_gap_days=float(_env("M2_DORMANCY_GAP_DAYS", "7")),
            ttl_interval_sec=float(_env("M2_TTL_INTERVAL_SEC", "60")),
            max_hops=int(_env("M2_MAX_HOPS", "3")),
            max_nodes=int(_env("M2_MAX_NODES", "1000")),
            max_edges_per_node=int(_env("M2_MAX_EDGES_PER_NODE", "200")),
            preload_file=_env("M2_PRELOAD_FILE", ""),
        )

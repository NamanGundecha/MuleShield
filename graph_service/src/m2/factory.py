from __future__ import annotations

from typing import Optional

from .config import Settings
from .store_base import GraphStore


def create_store(settings: Optional[Settings] = None) -> GraphStore:
    settings = settings or Settings.from_env()
    if settings.backend == "memory":
        from .memory_store import MemoryGraphStore

        return MemoryGraphStore(settings)
    if settings.backend == "neo4j":
        from .neo4j_store import Neo4jGraphStore

        return Neo4jGraphStore(settings)
    raise ValueError(f"unknown backend {settings.backend!r} (use 'neo4j' or 'memory')")

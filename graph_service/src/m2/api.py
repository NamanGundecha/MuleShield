"""get_subgraph HTTP API (FastAPI).

    uvicorn m2.api:app --port 8000          # docs at /docs

M3/M4 can also skip HTTP and call `store.get_subgraph(...)` in-process via m2.factory.create_store.
No authentication: this is a prototype service for the college demo, not for production.
"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from pydantic import BaseModel

from .config import Settings
from .factory import create_store
from .models import SubgraphResponse, TxnEvent, to_cytoscape, uid
from .pipeline import IngestPipeline, read_events_file
from .store_base import GraphStore

log = logging.getLogger("m2.api")


class EventsIn(BaseModel):
    events: list[dict]


def create_app(settings: Optional[Settings] = None, store: Optional[GraphStore] = None) -> FastAPI:
    owns_store = store is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        cfg = settings or Settings.from_env()
        app.state.settings = cfg
        app.state.store = store or create_store(cfg)
        if owns_store and cfg.backend == "memory" and cfg.preload_file:
            res = IngestPipeline(app.state.store).process_stream(read_events_file(cfg.preload_file))
            log.info("preloaded %s: %s", cfg.preload_file, res.as_dict())
        yield
        if owns_store:
            app.state.store.close()

    app = FastAPI(
        title="MuleShield graph API (Member 2)",
        version="1.0.0",
        description="Multi-hop neighbourhood retrieval over the live transaction graph.",
        lifespan=lifespan,
    )

    def get_store(request: Request) -> GraphStore:
        return request.app.state.store

    @app.get("/health")
    def health(st: GraphStore = Depends(get_store)):
        ok = st.ping()
        if not ok:
            raise HTTPException(503, "graph store unreachable")
        return {"status": "ok", "backend": st.backend, "watermark_ms": st.watermark()}

    @app.get("/subgraph", response_model=SubgraphResponse)
    def subgraph(
        sender: str = Query(..., min_length=1),
        receiver: str = Query(..., min_length=1),
        hops: int = Query(3, ge=0, le=5),
        window_minutes: Optional[float] = Query(None, gt=0, description="Only edges newer than this"),
        max_nodes: Optional[int] = Query(None, ge=2, le=5000),
        st: GraphStore = Depends(get_store),
    ):
        return st.get_subgraph(sender, receiver, hops=hops, window_minutes=window_minutes, max_nodes=max_nodes)

    @app.get("/subgraph/cytoscape")
    def subgraph_cytoscape(
        sender: str = Query(..., min_length=1),
        receiver: str = Query(..., min_length=1),
        hops: int = Query(3, ge=0, le=5),
        window_minutes: Optional[float] = Query(None, gt=0),
        max_nodes: Optional[int] = Query(None, ge=2, le=5000),
        st: GraphStore = Depends(get_store),
    ):
        """Same data as /subgraph, shaped as Cytoscape.js `elements` for M5's dashboard."""
        sg = st.get_subgraph(sender, receiver, hops=hops, window_minutes=window_minutes, max_nodes=max_nodes)
        return {**to_cytoscape(sg), "meta": sg["meta"]}

    @app.get("/accounts/{account_id}")
    def account(account_id: str, st: GraphStore = Depends(get_store)):
        node = st.get_account(account_id)
        if node is None:
            raise HTTPException(404, "account not in graph")
        return {"account_id": account_id, **node["props"]}

    @app.post("/events")
    def post_events(body: EventsIn, st: GraphStore = Depends(get_store)):
        """Dev/mock helper: push events straight into the graph (bypasses Kafka). Max 1000 per call."""
        if len(body.events) > 1000:
            raise HTTPException(413, "max 1000 events per call")
        return IngestPipeline(st).process(body.events).as_dict()

    @app.get("/stats")
    def stats(st: GraphStore = Depends(get_store)):
        return st.stats()

    @app.post("/admin/expire")
    def expire(st: GraphStore = Depends(get_store)):
        return st.expire()

    return app


app = create_app()

"""Frozen data contracts: the transaction event (input) and the subgraph (output).

JSON Schemas generated from these models live in schemas/ (run `make schemas`).
Do not change a field without telling M1, M3, M4 and M5.
"""
from __future__ import annotations

import math

import ipaddress
from datetime import datetime, timezone
from typing import Any, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

NodeType = Literal["Account", "Device", "IP", "UPI"]
EdgeType = Literal["TRANSACTED", "LOGGED_IN", "HAS_UPI"]

UID_PREFIX = {"Account": "A", "Device": "D", "IP": "I", "UPI": "U"}
PREFIX_TYPE = {v: k for k, v in UID_PREFIX.items()}


def uid(node_type: str, key: str) -> str:
    return f"{UID_PREFIX[node_type]}:{key}"


def uid_type(u: str) -> str:
    return PREFIX_TYPE[u.split(":", 1)[0]]


def uid_key(u: str) -> str:
    return u.split(":", 1)[1]


MAX_TS_MS = 4_102_444_800_000  # 2100-01-01 UTC; anything later is a data error, not a date


def _bounded(ms: int) -> int:
    if not 0 < ms < MAX_TS_MS:
        raise ValueError("timestamp out of range (must be between 1970 and 2100)")
    return ms


def to_epoch_ms(v: Any) -> int:
    """Accept epoch seconds, epoch milliseconds, datetime, or ISO-8601 string -> epoch ms.

    Always raises ValueError (never OverflowError etc.) for junk, so a malformed message can
    only ever be dead-lettered, never crash the consumer.
    """
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        try:
            return _bounded(int(round(v.timestamp() * 1000)))
        except (OverflowError, OSError) as exc:
            raise ValueError("timestamp out of range") from exc
    if isinstance(v, bool):
        raise ValueError("timestamp must not be a boolean")
    if isinstance(v, (int, float)):
        x = float(v)
        if not math.isfinite(x):
            raise ValueError("timestamp must be finite")
        if x <= 0:
            raise ValueError("timestamp must be positive")
        if x < 1e11:  # looks like seconds
            x *= 1000.0
        return _bounded(int(x))
    if isinstance(v, str):
        s = v.strip()
        try:
            return to_epoch_ms(float(s))
        except ValueError:
            pass
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return to_epoch_ms(datetime.fromisoformat(s))
    raise ValueError(f"unsupported timestamp type: {type(v).__name__}")


class TxnEvent(BaseModel):
    """One ReqPay-style payment event. Unknown fields (e.g. M1's labels) are ignored on purpose:
    labels must never enter the graph, or the model would train on leaked answers."""

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    txn_id: str = Field(min_length=1, max_length=64, description="Globally unique transaction id")
    sender: str = Field(min_length=1, max_length=128, description="Sender account id")
    receiver: str = Field(min_length=1, max_length=128, description="Receiver account id")
    amount: float = Field(gt=0, lt=1e12, allow_inf_nan=False, description="Amount in INR (rounded to 2 decimals)")
    device_id: str = Field(min_length=1, max_length=128, description="Device the sender used")
    ip: str = Field(description="IPv4 or IPv6 address of the sender session")
    geo: Optional[str] = Field(
        default=None,
        description='City/region string, or "lat,lon". A {"lat":..,"lon":..} object is also accepted.',
    )
    timestamp: int = Field(
        description="Epoch milliseconds. Epoch seconds, ISO-8601 strings and datetimes are converted."
    )
    sender_upi: Optional[str] = Field(default=None, max_length=128)
    receiver_upi: Optional[str] = Field(default=None, max_length=128)

    @field_validator("timestamp", mode="before")
    @classmethod
    def _ts(cls, v: Any) -> int:
        return to_epoch_ms(v)

    @field_validator("amount")
    @classmethod
    def _amount_2dp(cls, v: float) -> float:
        # Same rounding in Python and Cypher (counters would otherwise drift between backends).
        r = round(v, 2)
        if r <= 0:
            raise ValueError("amount must be at least 0.01")
        return r

    @field_validator("geo", mode="before")
    @classmethod
    def _geo(cls, v: Any) -> Optional[str]:
        if v is None or v == "":
            return None
        if isinstance(v, dict):
            lat, lon = v.get("lat"), v.get("lon", v.get("lng"))
            if lat is None or lon is None:
                raise ValueError("geo object needs lat and lon")
            return f"{float(lat):.4f},{float(lon):.4f}"
        if isinstance(v, (list, tuple)) and len(v) == 2:
            return f"{float(v[0]):.4f},{float(v[1]):.4f}"
        return str(v)

    @field_validator("ip")
    @classmethod
    def _ip(cls, v: str) -> str:
        return str(ipaddress.ip_address(v))  # raises ValueError on garbage

    @field_validator("sender_upi", "receiver_upi", mode="before")
    @classmethod
    def _empty_upi(cls, v: Any) -> Any:
        return None if v == "" else v

    @model_validator(mode="after")
    def _not_self(self) -> "TxnEvent":
        if self.sender == self.receiver:
            raise ValueError("sender and receiver must differ")
        return self

    @property
    def ts_ms(self) -> int:
        return self.timestamp


# ---------------------------------------------------------------------------------------
# get_subgraph response contract
# ---------------------------------------------------------------------------------------
class SubgraphNode(BaseModel):
    id: str = Field(description='Unique node id, e.g. "A:acc_1", "D:dev_9", "I:10.0.0.1", "U:a@upi"')
    type: NodeType
    key: str = Field(description="Natural key without the prefix")
    hop: int = Field(description="Shortest distance from a seed account (seeds = 0)")
    known: bool = Field(description="False if the account has never been seen (cold start)")
    props: dict[str, Any] = Field(default_factory=dict)


class SubgraphEdge(BaseModel):
    id: str
    source: str
    target: str
    type: EdgeType
    props: dict[str, Any] = Field(default_factory=dict)


class SubgraphMeta(BaseModel):
    node_count: int
    edge_count: int
    truncated: bool = Field(description="True if max_nodes was hit")
    capped_nodes: int = Field(description="Nodes whose edge list hit max_edges_per_node (approximate)")
    latency_ms: float
    backend: str


class SubgraphResponse(BaseModel):
    sender: str
    receiver: str
    hops: int
    window_minutes: Optional[float] = None
    watermark_ms: int = Field(description="Newest event timestamp ingested so far")
    nodes: list[SubgraphNode]
    edges: list[SubgraphEdge]
    meta: SubgraphMeta


def to_cytoscape(sg: dict) -> dict:
    """Convert a subgraph dict into Cytoscape.js `elements` (for M5's dashboard)."""
    return {
        "elements": {
            "nodes": [
                {
                    "data": {
                        "id": n["id"],
                        "label": n["key"],
                        "type": n["type"],
                        "hop": n["hop"],
                        "known": n["known"],
                        **n["props"],
                    }
                }
                for n in sg["nodes"]
            ],
            "edges": [
                {
                    "data": {
                        "id": e["id"],
                        "source": e["source"],
                        "target": e["target"],
                        "type": e["type"],
                        **e["props"],
                    }
                }
                for e in sg["edges"]
            ],
        }
    }

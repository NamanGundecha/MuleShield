# Contracts (freeze these in Week 1)

Machine-readable versions: `schemas/txn_event.schema.json` (input) and `schemas/subgraph.schema.json` (output).
Generated from `src/m2/models.py`; a test fails if they drift. **Change a field → tell everyone.**

## 1. Event in (M1 → M2): topic `txn.events`

JSON, one message per payment, **key = `sender`** (so one account's payments stay ordered inside a partition).

| Field | Required | Type / rule |
|---|---|---|
| `txn_id` | yes | string, unique per transaction (duplicates are ignored) |
| `sender`, `receiver` | yes | account ids; must differ |
| `amount` | yes | finite number, 0.01 ≤ amount < 1e12 (INR); rounded to 2 decimals |
| `device_id` | yes | string, the sender's device |
| `ip` | yes | valid IPv4 / IPv6 |
| `timestamp` | yes | epoch ms (epoch seconds, ISO-8601, numeric strings also accepted); must be between 1970 and 2100 |
| `geo` | no | `"Pune"`, `"19.07,72.87"`, `{"lat":..,"lon":..}` or `[lat, lon]` |
| `sender_upi`, `receiver_upi` | no | UPI ID, creates `UPI` nodes and `HAS_UPI` edges |
| anything else (e.g. `label`) | ignored | **never stored**, so labels cannot leak into the graph |

Rejected messages go to topic `txn.dlq` with an `error` header.

### Questions to settle with M1 in the one-time Week-1 sync
1. Are `sender`/`receiver` **account ids**, and do UPI ids come separately (`sender_upi`)? (assumed yes)
2. Timestamp format and timezone? (anything above works; naive datetimes are read as UTC)
3. Topic names `txn.events` / `txn.dlq`, key = sender. Partitions: 3 now (see limitations in the README), 1 if strict ordering matters.
4. Does M1's generator guarantee unique `txn_id`s? Run `python scripts/validate_events.py <file>` on their first sample on day 2-3.
5. Which accounts are dormant in M1's scenarios? M2's threshold is 7 idle days (`M2_DORMANCY_GAP_DAYS`): M1's "dormant" gaps must be longer.

## 2. Subgraph out (M2 → M3, M4, M5)

`GET /subgraph?sender=&receiver=&hops=3&window_minutes=60` or `store.get_subgraph(...)`.

```jsonc
{
  "sender": "victim_01", "receiver": "mule_01", "hops": 3, "window_minutes": 60,
  "watermark_ms": 1793559660000,                 // newest event ingested
  "nodes": [
    {"id": "A:mule_01", "type": "Account", "key": "mule_01", "hop": 0, "known": true,
     "props": {"first_seen": 1.., "last_seen": 1.., "in_count": 1, "out_count": 1,
               "in_amount": 4999.0, "out_amount": 4900.0}},
    {"id": "D:dev_emu_01", "type": "Device", "key": "dev_emu_01", "hop": 1, "known": true, "props": {...}}
  ],
  "edges": [
    {"id": "T:tx_00042", "source": "A:victim_01", "target": "A:mule_01", "type": "TRANSACTED",
     "props": {"txn_id": "tx_00042", "amount": 4999.0, "ts": 1793..., "device_id": "..", "ip": "..", "geo": ".."}}
  ],
  "meta": {"node_count": 57, "edge_count": 80, "truncated": false, "capped_nodes": 0,
           "latency_ms": 3.2, "backend": "neo4j"}
}
```

Rules every consumer can rely on:
- Node ids: `A:` account, `D:` device, `I:` IP, `U:` UPI. Edge `source → target` keeps the payment direction.
- `hop` = shortest distance from the nearer seed (the sender and receiver are hop 0).
- The result includes edges **between** returned nodes (induced subgraph), so cycles are complete.
- `known: false` on an account = never seen before (cold start; `props` is empty). This is not an error.
- The in-flight transaction is **included** (the event is ingested before the subgraph is requested).
- `truncated: true` = `max_nodes` hit; the subgraph is a sample. `capped_nodes > 0` = some node had more edges than the per-node cap (keeps the most recent).
- Times are epoch ms; amounts INR.

## 3. What each teammate should do with it

| Member | Use |
|---|---|
| **M3** | Day 1: `python scripts/export_subgraphs.py <M1 file>` gives per-transaction subgraphs offline; `from m2.export import to_networkx`. Later: swap the offline call for `get_subgraph()` — same JSON, so `features.py` does not change. Dormancy: `props.wake_gap_ms`, `props.wake_ts` on Account nodes. |
| **M4** | Training files: same export script (each subgraph holds **only events up to that transaction**, so no future leakage). Inference: `get_subgraph` with the same `hops`/`window_minutes` you trained with. **Train and serve with identical window settings.** |
| **M5** | Dashboard: `GET /subgraph/cytoscape` returns Cytoscape.js `elements`. While the real stack is not ready, run `make api-dev` (in-memory + sample data) and build against it. `POST /events` lets the demo inject scenarios without Kafka. |
| **M1** | Send a sample file on Days 2-3; run `validate_events.py` on it; agree the 5 questions above. |

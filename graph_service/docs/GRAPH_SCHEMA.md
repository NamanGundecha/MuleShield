# Graph schema

Implemented in `cypher/schema.cypher` (constraints/indexes) and `src/m2/neo4j_store.py` (upserts).
The in-memory store mirrors it property for property.

## Nodes

Every node has the shared label `:Entity` plus one type label. `uid` is globally unique, so any node is found with one index lookup.

| Label | `uid` | Natural key | Properties |
|---|---|---|---|
| `Account` | `A:<account_id>` | `account_id` | `first_seen`, `last_seen`, `prev_seen`*, `wake_gap_ms`*, `wake_ts`*, `in_count`, `out_count`, `in_amount`, `out_amount` |
| `Device` | `D:<device_id>` | `device_id` | `first_seen`, `last_seen` |
| `IP` | `I:<ip>` | `ip` | `first_seen`, `last_seen` |
| `UPI` (the "UPI ID") | `U:<vpa>` | `upi_id` | `first_seen`, `last_seen` |

\* absent until they apply. All times are **epoch milliseconds**. Amounts are INR.

`Meta {key:'watermark'}`: one bookkeeping node holding the newest event timestamp ingested (used as the "now" for windows and TTL).

### Why these Account properties exist (the detectors' raw material)

| Property | Used by | Meaning |
|---|---|---|
| `in_count`, `out_count`, `in_amount`, `out_amount` | M3 fan-in/out, pass-through ratio | Lifetime totals; replays do not double-count |
| `first_seen` | M3 / M4 features | Account age: new accounts are riskier |
| `last_seen`, `prev_seen` | M3 | `prev_seen` = last activity *before* the most recent one (current inactivity gap) |
| `wake_gap_ms`, `wake_ts` | **M3 dormancy awakening** | Set when an account was silent for ≥ `M2_DORMANCY_GAP_DAYS` (default 7): how long, and when it woke. **Persist after the next event**, unlike `prev_seen`, so the signal is still there when the money is forwarded 60 s later |

Dormancy test for M3: `wake_gap_ms` large **and** inflow (TRANSACTED edges into the account with `ts ≥ wake_ts`) large relative to history.

## Relationships

| Type | Direction | Properties | Meaning | One per... |
|---|---|---|---|---|
| `TRANSACTED` | `(Account)-[:TRANSACTED]->(Account)` | `txn_id`, `amount`, `ts`, `device_id`, `ip`, `geo` | A payment | transaction (`txn_id`) |
| `LOGGED_IN` | `(Account)-[:LOGGED_IN]->(Device \| IP)` | `first_ts`, `ts` (last), `count`, `geo` | The sender's session used this device/IP | account-device and account-IP pair, aggregated |
| `HAS_UPI` | `(Account)-[:HAS_UPI]->(UPI)` | `ts` | Account is reachable under this UPI ID | pair |

All three carry `ts`, so one window filter (`ts >= since`) works on every edge type.
Only the **sender's** device and IP are known from a payment event, so only senders get `LOGGED_IN` edges.

```
(victim_01)-[:TRANSACTED {amount:4999}]->(mule_01)-[:TRANSACTED]->(cashout_01)
(mule_01)-[:LOGGED_IN]->(Device dev_emu_01)<-[:LOGGED_IN]-(mule_02)      <- shared-device cluster
```

Shared infrastructure is a **2-hop path through a Device/IP node**, which is why the default is `hops=3`
(account → device → account is 2, plus one more layer of payments).

## Constraints and indexes

| Purpose | Statement |
|---|---|
| Unique node ids (backing index for every MERGE/lookup) | `Entity.uid` unique |
| Natural-key lookups for analysts/M3 | `Account.account_id`, `Device.device_id`, `IP.ip`, `UPI.upi_id` |
| Time windows and TTL | `Account.last_seen`; `ts` on `TRANSACTED`, `LOGGED_IN`, `HAS_UPI` |
| Idempotent ingestion | `TRANSACTED.txn_id` |

## Time-window / TTL strategy

| What | Rule | Why |
|---|---|---|
| Edges | deleted when `ts` is older than **24 h** (`M2_EDGE_TTL_HOURS`) | Brief says only recent behaviour matters; bounds graph size and hop cost |
| Orphan Device / IP / UPI nodes | deleted as soon as they have no edges | Nothing left to say about them |
| Account nodes | **kept** 90 days past `last_seen` (`M2_ACCOUNT_TTL_DAYS`), then deleted if edge-less | Dormancy needs *old* history; edges are short-lived, accounts are not |
| "Now" | newest event timestamp (`M2_TTL_CLOCK=event`) or wall clock (`wall`) | Event time is correct for replayed synthetic data |
| Who deletes | `TTLWorker` thread inside the **one** ingest consumer, every 60 s | One deleter avoids races; `POST /admin/expire` forces a pass |
| Per-query window | `window_minutes` on `get_subgraph` | Detectors use e.g. 5 min / 60 min regardless of the 24 h retention |

## Ingestion semantics

- **Idempotent on `txn_id`:** a re-delivered event changes nothing (including counters).
- **At-least-once:** the consumer commits Kafka offsets only after the batch is written; a crash causes a harmless replay.
- **Invalid events** go to the dead-letter topic `txn.dlq` with an `error` header; they never block valid ones.
- **Unknown fields are ignored** (M1's labels must not enter the graph).

## Handy queries for the Neo4j browser (http://localhost:7474)

```cypher
// the fan-out
MATCH (a:Account {account_id:'victim_01'})-[t:TRANSACTED]->(m) RETURN a, t, m;

// devices shared by 3+ accounts
MATCH (d:Device)<-[:LOGGED_IN]-(a:Account)
WITH d, collect(a.account_id) AS accounts WHERE size(accounts) >= 3
RETURN d.device_id, accounts;

// directed 3-cycles (expensive on big graphs; fine for the sample)
MATCH p = (a:Account)-[:TRANSACTED*3]->(a) RETURN p LIMIT 10;

// accounts that woke up after a long silence
MATCH (a:Account) WHERE a.wake_gap_ms IS NOT NULL
RETURN a.account_id, a.wake_gap_ms / 86400000.0 AS idle_days, a.wake_ts ORDER BY idle_days DESC;
```

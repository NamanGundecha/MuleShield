// MuleShield graph schema (Neo4j 5.x). Idempotent: safe to run repeatedly.
// Applied by scripts/init_schema.py (statements are separated by semicolons).
//
// Every entity node carries the shared label :Entity plus one type label.
// The single uniqueness constraint on Entity.uid gives every lookup an index.
// uid format: "A:<account_id>", "D:<device_id>", "I:<ip>", "U:<upi_id>"

// ---- node constraints (each also creates a backing index) -------------------------------
CREATE CONSTRAINT entity_uid IF NOT EXISTS FOR (e:Entity) REQUIRE e.uid IS UNIQUE;
CREATE CONSTRAINT meta_key IF NOT EXISTS FOR (m:Meta) REQUIRE m.key IS UNIQUE;

// ---- lookup by natural key (used by analysts / M3 queries) ------------------------------
CREATE INDEX account_id_idx IF NOT EXISTS FOR (a:Account) ON (a.account_id);
CREATE INDEX device_id_idx IF NOT EXISTS FOR (d:Device) ON (d.device_id);
CREATE INDEX ip_idx IF NOT EXISTS FOR (i:IP) ON (i.ip);
CREATE INDEX upi_id_idx IF NOT EXISTS FOR (u:UPI) ON (u.upi_id);

// ---- time indexes: window filter in get_subgraph and TTL deletion -----------------------
CREATE INDEX account_last_seen_idx IF NOT EXISTS FOR (a:Account) ON (a.last_seen);
CREATE INDEX txn_ts_idx IF NOT EXISTS FOR ()-[r:TRANSACTED]-() ON (r.ts);
CREATE INDEX login_ts_idx IF NOT EXISTS FOR ()-[r:LOGGED_IN]-() ON (r.ts);
CREATE INDEX hasupi_ts_idx IF NOT EXISTS FOR ()-[r:HAS_UPI]-() ON (r.ts);

// ---- idempotent ingestion: duplicate txn_id check ---------------------------------------
CREATE INDEX txn_id_idx IF NOT EXISTS FOR ()-[r:TRANSACTED]-() ON (r.txn_id);

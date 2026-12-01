import json

import pytest

from m2.memory_store import MemoryGraphStore
from m2.pipeline import IngestPipeline, parse_event, read_events_file
from conftest import SAMPLE, make_settings

GOOD = {"txn_id": "t1", "sender": "a", "receiver": "b", "amount": 5, "device_id": "d", "ip": "10.0.0.1",
        "timestamp": "2026-11-01T10:00:00Z"}


def new_pipe(dlq=None):
    return IngestPipeline(MemoryGraphStore(make_settings(backend="memory")), dlq=dlq)


def test_parse_accepts_bytes_str_dict():
    assert parse_event(json.dumps(GOOD).encode()).txn_id == "t1"
    assert parse_event(json.dumps(GOOD)).txn_id == "t1"
    assert parse_event(GOOD).txn_id == "t1"


def test_invalid_messages_go_to_dlq_and_good_ones_still_land():
    dead = []
    pipe = new_pipe(dlq=lambda raw, why: dead.append((raw, why)))
    res = pipe.process([
        json.dumps(GOOD).encode(),
        b"{not json",
        json.dumps({**GOOD, "txn_id": "t2", "amount": -1}),
        b"\xff\xfe\x00",                                  # not utf-8
        {**GOOD, "txn_id": "t3", "ip": "bogus"},
        {**GOOD, "txn_id": "t4", "receiver": "c"},
    ])
    assert (res.received, res.inserted, res.invalid) == (6, 2, 4)
    assert len(dead) == 4 and all(why for _, why in dead)
    assert pipe.store.stats()["edges"]["TRANSACTED"] == 2


def test_duplicate_delivery_is_idempotent():
    pipe = new_pipe()
    r1 = pipe.process([GOOD])
    r2 = pipe.process([GOOD, GOOD])
    assert (r1.inserted, r2.inserted, r2.duplicates) == (1, 0, 2)
    acct = pipe.store.get_account("a")["props"]
    assert acct["out_count"] == 1 and acct["out_amount"] == 5     # counters not double-counted


def test_batch_is_applied_in_timestamp_order():
    pipe = new_pipe()
    later = {**GOOD, "txn_id": "t9", "timestamp": "2026-11-01T11:00:00Z"}
    pipe.process([later, GOOD])                                   # arrives out of order within a batch
    a = pipe.store.get_account("a")["props"]
    assert a["prev_seen"] < a["last_seen"] and a["first_seen"] == a["prev_seen"]


def test_process_stream_batches():
    pipe = new_pipe()
    events = [{**GOOD, "txn_id": f"t{i}", "timestamp": 1_700_000_000_000 + i} for i in range(25)]
    assert pipe.process_stream(events, batch_size=10).inserted == 25


def test_read_files_all_formats(tmp_path):
    rows = [{**GOOD, "txn_id": f"t{i}"} for i in range(3)]
    (tmp_path / "e.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n\n")
    (tmp_path / "e.json").write_text(json.dumps(rows))
    (tmp_path / "e2.json").write_text(json.dumps({"events": rows}))
    import csv
    with open(tmp_path / "e.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(GOOD) + ["geo"]); w.writeheader()
        for r in rows: w.writerow(r)
    for name in ("e.jsonl", "e.json", "e2.json", "e.csv"):
        got = list(read_events_file(tmp_path / name))
        assert len(got) == 3, name
        assert new_pipe().process_stream(got).inserted == 3, name
    with pytest.raises(ValueError):
        list(read_events_file(tmp_path / "e.xml"))


def test_parquet_roundtrip(tmp_path):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    df = pd.DataFrame([{**GOOD, "txn_id": f"t{i}", "geo": None} for i in range(3)])
    df.to_parquet(tmp_path / "e.parquet")
    assert new_pipe().process_stream(read_events_file(tmp_path / "e.parquet")).inserted == 3


def test_sample_file_is_fully_valid():
    res = new_pipe().process_stream(read_events_file(SAMPLE))
    assert res.invalid == 0 and res.inserted == 105

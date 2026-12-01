"""KafkaGraphConsumer against a fake confluent_kafka: checks the at-least-once contract
(commit only after the graph write; bad messages go to the DLQ) without a broker."""
import json
import signal
import sys
import types

import pytest

from conftest import T0, make_settings
from m2.memory_store import MemoryGraphStore

GOOD = lambda i: json.dumps({"txn_id": f"t{i}", "sender": "a", "receiver": f"b{i}", "amount": 1,  # noqa: E731
                             "device_id": "d", "ip": "10.0.0.1", "timestamp": T0 + i}).encode()


class Msg:
    def __init__(self, v): self._v = v
    def value(self): return self._v
    def error(self): return None


class FakeConsumer:
    instances = []

    def __init__(self, conf):
        self.conf, self.batches, self.commits, self.closed, self.on_empty = conf, [], 0, False, None
        FakeConsumer.instances.append(self)

    def subscribe(self, topics): self.topics = topics

    def consume(self, num_messages, timeout):
        if self.batches:
            return [Msg(v) for v in self.batches.pop(0)]
        if self.on_empty:
            self.on_empty()
        return []

    def commit(self, asynchronous=True): self.commits += 1
    def close(self): self.closed = True


class FakeProducer:
    sent = []
    fail = False          # simulate undeliverable dead-letter messages

    def __init__(self, conf): self._pending = []
    def produce(self, topic, value=None, headers=None, callback=None, **kw):
        FakeProducer.sent.append((topic, value, headers)); self._pending.append(callback)
    def poll(self, t): pass
    def flush(self, t=None):
        for cb in self._pending:
            if cb:
                cb("UNKNOWN_TOPIC_OR_PART" if FakeProducer.fail else None, None)
        self._pending = []
        return 0


@pytest.fixture
def fake_kafka(monkeypatch):
    mod = types.ModuleType("confluent_kafka")
    mod.Consumer, mod.Producer = FakeConsumer, FakeProducer
    monkeypatch.setitem(sys.modules, "confluent_kafka", mod)
    FakeConsumer.instances.clear(); FakeProducer.sent.clear(); FakeProducer.fail = False
    saved = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
    yield
    for s, h in saved.items():
        signal.signal(s, h)


def test_commits_after_write_and_dead_letters_bad_messages(fake_kafka):
    from m2.kafka_consumer import KafkaGraphConsumer
    store = MemoryGraphStore(make_settings(backend="memory"))
    kc = KafkaGraphConsumer(store)
    kc.consumer.batches = [[GOOD(1), b"{garbage", GOOD(2)], [GOOD(3), GOOD(1)]]   # second batch re-delivers t1
    kc.consumer.on_empty = kc.stop
    stats = kc.run()
    assert (stats.received, stats.inserted, stats.invalid, stats.duplicates) == (5, 3, 1, 1)
    assert kc.consumer.commits == 2 and kc.consumer.closed
    assert store.stats()["edges"]["TRANSACTED"] == 3
    topic, payload, headers = FakeProducer.sent[0]
    assert topic == store.settings.kafka_dlq_topic and payload == b"{garbage" and headers[0][0] == "error"
    assert kc.consumer.conf["enable.auto.commit"] is False


def test_no_commit_when_graph_write_fails(fake_kafka):
    from m2.kafka_consumer import KafkaGraphConsumer
    store = MemoryGraphStore(make_settings(backend="memory"))

    def boom(_events): raise ConnectionError("neo4j down")

    store.upsert_many = boom
    kc = KafkaGraphConsumer(store)
    kc.consumer.batches = [[GOOD(1)]]
    with pytest.raises(ConnectionError):
        kc.run()
    assert kc.consumer.commits == 0 and kc.consumer.closed      # offsets stay uncommitted -> redelivery on restart


def test_failed_dead_letter_delivery_is_loud_and_not_committed(fake_kafka):
    from m2.kafka_consumer import KafkaGraphConsumer
    FakeProducer.fail = True
    store = MemoryGraphStore(make_settings(backend="memory"))
    kc = KafkaGraphConsumer(store)
    kc.consumer.batches = [[GOOD(1), b"{garbage"]]
    with pytest.raises(RuntimeError, match="dead-letter delivery failed"):
        kc.run()
    assert kc.consumer.commits == 0          # batch will be re-read, bad message not lost


def test_poison_pill_messages_never_crash_the_consumer(fake_kafka):
    from m2.kafka_consumer import KafkaGraphConsumer
    store = MemoryGraphStore(make_settings(backend="memory"))
    kc = KafkaGraphConsumer(store)
    base = {"txn_id": "p", "sender": "a", "receiver": "b", "amount": 5, "device_id": "d", "ip": "10.0.0.1"}
    poison = [
        json.dumps({**base, "timestamp": 1e999}),             # parses to inf -> used to raise OverflowError
        json.dumps({**base, "timestamp": 1e30}),               # absurd, would overflow int64 in Neo4j
        json.dumps({**base, "timestamp": 1_700_000_000_000, "amount": 1e999}),
        json.dumps({**base, "timestamp": "9999-12-31T00:00:00Z"}),
        json.dumps({**base, "timestamp": "0001-01-01T00:00:00Z"}),
        json.dumps({**base, "timestamp": 1_700_000_000_000, "amount": 0.001}),
        json.dumps([1, 2, 3]), json.dumps("string"), json.dumps(None), b"\x00\xff", b"",
    ]
    kc.consumer.batches = [[m if isinstance(m, bytes) else m.encode() for m in poison] + [GOOD(1)]]
    kc.consumer.on_empty = kc.stop
    stats = kc.run()
    assert stats.invalid == len(poison) and stats.inserted == 1       # all dead-lettered, good one still lands
    assert kc.consumer.commits == 1

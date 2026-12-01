import time

from conftest import HOUR, T0, ev
from m2.ttl import TTLWorker


def test_worker_expires_in_background_and_survives_errors(mem):
    mem.upsert_many([ev("old", "a", "b", t=T0), ev("new", "c", "d", t=T0 + 30 * HOUR)])
    calls = {"n": 0}
    real = mem.expire

    def flaky(*a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")        # first pass fails; worker must keep going
        return real(*a, **k)

    mem.expire = flaky
    w = TTLWorker(mem, interval_sec=0.05)
    w.start()
    deadline = time.time() + 3
    while time.time() < deadline and mem.stats()["edges"]["TRANSACTED"] != 1:
        time.sleep(0.02)
    w.stop()
    assert calls["n"] >= 2 and mem.stats()["edges"]["TRANSACTED"] == 1

import queue
import threading
import time
from types import SimpleNamespace

import pytest
from tests.fakes import FakeStream

from wikistream import rmq


@pytest.fixture
def stream():
    return FakeStream(), "m13-unit"


def msgs(n, start=0):
    return [(f"m{i}".encode(), {"event_id": f"e{i}"}) for i in range(start, start + n)]


def next_delivery(it, ticks=200):
    for _ in range(ticks):
        d = next(it)
        if d is not None:
            return d
    raise AssertionError("no delivery")


def offsets(s, name):
    return [d.offset for d in s.read_range(name, 0, s.tail_offset(name))]


def bodies(deliveries):
    return [d.body for d in deliveries]


def test_tail_offset_is_zero_on_an_empty_stream_then_the_next_offset(stream):
    s, name = stream
    assert s.tail_offset(name) == 0
    s.publish_batch(name, msgs(3))
    it = s.consume(name, 0, prefetch=10, idle_s=0.05)
    first = [next_delivery(it) for _ in range(3)]
    assert s.tail_offset(name) == first[-1].offset + 1
    s.publish_batch(name, msgs(2, 3))
    more = [next_delivery(it) for _ in range(2)]
    it.close()
    assert bodies(first + more) == [b"m0", b"m1", b"m2", b"m3", b"m4"]
    assert s.tail_offset(name) == more[-1].offset + 1


def test_read_range_is_half_open_ordered_and_returns_at_the_tail(stream):
    s, name = stream
    s.publish_batch(name, msgs(5))
    o = offsets(s, name)
    assert len(o) == 5 and o == sorted(set(o))
    got = [(d.body, d.headers) for d in s.read_range(name, o[1], o[3])]
    assert got == [(b"m1", {"event_id": "e1"}), (b"m2", {"event_id": "e2"})]
    assert bodies(s.read_range(name, o[2] + 1, 1000)) == [b"m3", b"m4"]
    assert list(s.read_range(name, o[4] + 1, 1000)) == []
    assert list(s.read_range(name, o[4], o[4])) == []


def test_consume_starts_at_offset_then_ticks_idle_then_sees_new_records(stream):
    s, name = stream
    s.publish_batch(name, msgs(4))
    o = offsets(s, name)
    it = s.consume(name, o[2] + 1, prefetch=10, idle_s=0.05)
    assert next_delivery(it).body == b"m3"
    assert next(it) is None
    s.publish_batch(name, msgs(1, 4))
    d = next_delivery(it)
    assert (d.offset > o[3], d.body) == (True, b"m4")
    s.ack(d.tag)
    it.close()


def test_a_first_delivery_near_the_timeout_still_drains_the_whole_chunk(monkeypatch):
    monkeypatch.setattr(rmq, "FIRST_DELIVERY_S", 0.5)
    s = rmq.Stream.__new__(rmq.Stream)
    s._conn = SimpleNamespace(is_closed=False)
    inbox = queue.Queue()
    ch = SimpleNamespace(is_closed=False, basic_ack=lambda tag: None, close=lambda: None)
    s._open = lambda stream, offset, prefetch: (ch, inbox)

    def pump():
        time.sleep(0.4)
        for n in range(12):
            inbox.put((n + 1, {"x-stream-offset": n}, b"x"))
            time.sleep(0.12)

    threading.Thread(target=pump, daemon=True).start()
    assert s.tail_offset("any") == 12

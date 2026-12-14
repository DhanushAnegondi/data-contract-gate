import pytest
from tests.fakes import FakeStream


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


def test_tail_offset_is_zero_on_an_empty_stream_then_the_next_offset(stream):
    s, name = stream
    assert s.tail_offset(name) == 0
    s.publish_batch(name, msgs(3))
    assert s.tail_offset(name) == 3
    s.publish_batch(name, msgs(2, 3))
    assert s.tail_offset(name) == 5


def test_read_range_is_half_open_ordered_and_returns_at_the_tail(stream):
    s, name = stream
    s.publish_batch(name, msgs(5))
    got = [(d.offset, d.body, d.headers) for d in s.read_range(name, 1, 3)]
    assert got == [(1, b"m1", {"event_id": "e1"}), (2, b"m2", {"event_id": "e2"})]
    assert [d.offset for d in s.read_range(name, 3, 1000)] == [3, 4]
    assert list(s.read_range(name, 5, 1000)) == []
    assert list(s.read_range(name, 4, 4)) == []


def test_consume_starts_at_offset_then_ticks_idle_then_sees_new_records(stream):
    s, name = stream
    s.publish_batch(name, msgs(4))
    it = s.consume(name, 2, prefetch=10, idle_s=0.05)
    assert [next_delivery(it).offset, next_delivery(it).offset] == [2, 3]
    assert next(it) is None
    s.publish_batch(name, msgs(1, 4))
    d = next_delivery(it)
    assert (d.offset, d.body) == (4, b"m4")
    s.ack(d.tag)
    it.close()

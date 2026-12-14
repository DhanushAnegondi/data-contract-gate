import json
import os
import time
import uuid

import httpx
import pika
import pytest
from tests.registry import drop_subjects
from tests.unit.wikistream.test_rmq import (
    test_consume_starts_at_offset_then_ticks_idle_then_sees_new_records,
    test_read_range_is_half_open_ordered_and_returns_at_the_tail,
    test_tail_offset_is_zero_on_an_empty_stream_then_the_next_offset,
)

from wikistream.rmq import Stream
from wikistream.schemas import RegistryUnavailable, SchemaCache, UnknownSchemaId

pytestmark = pytest.mark.integration

AMQP = os.environ.get("RABBITMQ_URL", "amqp://dcg:dcg_dev_rabbit@127.0.0.1:5672/%2F")
REGISTRY = os.environ.get("REGISTRY_URL", "http://127.0.0.1:8080/apis/ccompat/v7")
SCHEMA = {
    "type": "record",
    "name": "Probe",
    "fields": [{"name": "event_ts", "type": {"type": "long", "logicalType": "timestamp-millis"}}],
}


def fresh(prefix):
    return f"m13-{prefix}-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def stream():
    s = Stream(AMQP)
    name = fresh("seam")
    s.declare(name, "1D", 50_000_000)
    yield s, name
    s.close()


def test_read_range_below_first_retained_starts_there_and_offsets_skip_at_segment_rolls():
    s = Stream(AMQP)
    name = fresh("trunc")
    ch = pika.BlockingConnection(pika.URLParameters(AMQP)).channel()
    ch.queue_declare(
        name,
        durable=True,
        arguments={
            "x-queue-type": "stream",
            "x-max-length-bytes": 20_000,
            "x-stream-max-segment-size-bytes": 4096,
        },
    )
    for start in range(0, 1000, 100):
        s.publish_batch(name, [(b"x" * 200, {"i": i}) for i in range(start, start + 100)])
    tail = s.tail_offset(name)
    got = list(s.read_range(name, 0, tail))
    offsets = [d.offset for d in got]
    assert offsets[0] > 0 and offsets[-1] == tail - 1
    assert offsets == sorted(set(offsets))
    assert tail > 1000 and got[-1].headers["i"] == 999
    s.close()


def publish_rates():
    s = Stream(AMQP)
    name = fresh("rate")
    s.declare(name, "1D", 50_000_000)
    body = b"x" * 250
    conn = pika.BlockingConnection(pika.URLParameters(AMQP))
    ch = conn.channel()
    ch.confirm_delivery()
    t = time.perf_counter()
    for _ in range(2000):
        ch.basic_publish("", name, body)
    per_message = 2000 / (time.perf_counter() - t)
    conn.close()
    t = time.perf_counter()
    for _ in range(20):
        s.publish_batch(name, [(body, {})] * 1000)
    batched = 20_000 / (time.perf_counter() - t)
    lat = []
    for _ in range(200):
        t = time.perf_counter()
        s.publish_batch(name, [(body, {})] * 100)
        lat.append(time.perf_counter() - t)
    p99_ms = sorted(lat)[197] * 1000
    print(
        f"\nconfirm per message {per_message:.0f} msg/s; batch of 1000 {batched:.0f} msg/s; "
        f"batch of 100 p99 {p99_ms:.1f} ms"
    )
    assert s.tail_offset(name) == 2000 + 20_000 + 20_000
    s.close()
    return per_message, batched, p99_ms


def test_publish_batch_waits_for_confirms_once_per_batch_and_beats_per_message_confirms():
    per_message, batched, _ = publish_rates()
    assert batched > 3 * per_message


@pytest.mark.perf
@pytest.mark.skipif(not os.environ.get("RUN_PERF"), reason="perf: RUN_PERF=1, M3.1")
def test_publish_batch_of_100_p99_under_20_ms():
    assert publish_rates()[2] < 20


REGISTERED = []


@pytest.fixture(autouse=True)
def drop_registered():
    yield
    drop_subjects(REGISTRY, REGISTERED)
    REGISTERED.clear()


def register(subject, schema):
    REGISTERED.append(subject)
    r = httpx.post(f"{REGISTRY}/subjects/{subject}/versions", json={"schema": json.dumps(schema)})
    r.raise_for_status()
    return r.json()["id"]


def test_schema_cache_fetches_checks_subject_writes_disk_then_serves_offline(tmp_path):
    subject = fresh("subj")
    schema_id = register(subject, SCHEMA)
    cache = SchemaCache(REGISTRY, tmp_path, subject)
    assert cache.id_for(SCHEMA) == schema_id
    assert cache.by_id(schema_id)["name"] == "Probe"
    offline = SchemaCache("http://127.0.0.1:9/apis/ccompat/v7", tmp_path, subject)
    assert offline.by_id(schema_id)["name"] == "Probe"
    with pytest.raises(RegistryUnavailable):
        offline.by_id(schema_id + 100_000)


def test_schema_cache_rejects_an_id_registered_only_under_another_subject(tmp_path):
    subject, other = fresh("subj"), fresh("other")
    register(subject, SCHEMA)
    foreign = register(other, {**SCHEMA, "name": "Foreign"})
    cache = SchemaCache(REGISTRY, tmp_path, subject)
    with pytest.raises(UnknownSchemaId):
        cache.by_id(foreign)
    with pytest.raises(UnknownSchemaId):
        cache.by_id(987_654_321)
    with pytest.raises(UnknownSchemaId):
        cache.id_for({**SCHEMA, "name": "Never"})
    assert not list(tmp_path.rglob(f"{foreign}.avsc"))


SHARED_SUITE = (
    test_consume_starts_at_offset_then_ticks_idle_then_sees_new_records,
    test_read_range_is_half_open_ordered_and_returns_at_the_tail,
    test_tail_offset_is_zero_on_an_empty_stream_then_the_next_offset,
)

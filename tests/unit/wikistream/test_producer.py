import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import psycopg
import pytest
from psycopg import sql
from tests.fakes import FakeSchemaCache, FakeStream

from wikistream import producer, wire

ROOT = Path(__file__).resolve().parents[3]
SCHEMA = json.loads((ROOT / "contracts/wiki.recentchange/v1/schema.avsc").read_text())
P = 1_797_211_960_000


def fixture_lines():
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    return [line[6:] for line in text.splitlines() if line.startswith("data: ")]


def test_to_record_maps_sse_fields_to_contract_v1():
    event = json.loads(fixture_lines()[4])
    assert producer.to_record(event) == {
        "event_id": event["meta"]["id"],
        "wiki": "trwiktionary",
        "type": "new",
        "namespace": 0,
        "title": event["title"],
        "user": "editor-5",
        "bot": event["bot"],
        "minor": event.get("minor"),
        "timestamp": 1_797_211_900,
        "length_old": None,
        "length_new": 93,
    }


def test_encode_events_dead_letters_unmappable_lines_as_p01_and_skips_canary():
    good = fixture_lines()[0]
    no_wiki = json.loads(good) | {"meta": {"id": "m-1"}}
    del no_wiki["wiki"]
    bad_type = json.loads(good) | {"namespace": "zero", "meta": {"id": "m-2"}}
    canary = json.loads(good) | {"meta": {"id": "m-3", "domain": "canary"}}
    lines = [good, "not json", json.dumps(no_wiki), json.dumps(bad_type), json.dumps(canary)]
    raw, dead = producer.encode_events(lines, 7, wire.parse(SCHEMA), P)
    assert len(raw) == 1
    body, headers = raw[0]
    sid, record = wire.decode(body, FakeSchemaCache({7: SCHEMA}), wire.parse(SCHEMA))
    assert (sid, record["event_id"]) == (7, json.loads(good)["meta"]["id"])
    assert headers == {
        "event_id": record["event_id"],
        "produced_at_ms": P,
        "contract": "wiki-recentchange",
        "major": 1,
    }
    assert [(h["rule_id"], h["dlq_key"]) for _, h in dead] == [
        ("P01", "producer:sse:" + hashlib.sha256(b"not json").hexdigest()),
        ("P01", "producer:sse:m-1"),
        ("P01", "producer:sse:m-2"),
    ]
    assert dead[0][0] == b"not json"


ADMIN_DSN = os.environ.get(
    "DCG_TEST_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg"
)
SEEDED_ID = "seeded-checkpoint"


class Stop(Exception): ...


class Clock:
    def __init__(self):
        self.now = 0.0
        self.slept = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds

    def time(self):
        return 1_797_211_960 + self.now


@pytest.fixture
def run(tmp_path, monkeypatch):
    admin = psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=3)
    name = f"producer_{uuid4().hex[:10]}"
    admin.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    dsn = ADMIN_DSN.rsplit("/", 1)[0] + "/" + name
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("create schema ops")
        conn.execute((ROOT / "sql/migrations/0002_ops.sql").read_text())
        conn.execute(
            "insert into ops.producer_state values ('recentchange', %s, now())", (SEEDED_ID,)
        )
    for key, value in {
        "PG_DSN": dsn,
        "CONTRACTS_DIR": str(ROOT / "contracts"),
        "WIKI_SSE_URL": "https://sse.test/v2/stream/recentchange",
        "WIKI_UA": "test",
        "REGISTRY_URL": "http://registry.test",
        "SCHEMA_CACHE_DIR": str(tmp_path),
        "RABBITMQ_URL": "amqp://rabbit.test",
    }.items():
        monkeypatch.setenv(key, value)
    stream, clock = FakeStream(), Clock()
    monkeypatch.setattr(producer, "SchemaCache", lambda *a: FakeSchemaCache({7: SCHEMA}))
    monkeypatch.setattr(producer, "Stream", lambda url: stream)
    monkeypatch.setattr(producer, "time", clock)

    def go(handler):
        client = httpx.Client(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(httpx, "stream", client.stream)
        with client, pytest.raises(Stop):
            producer.main([])
        with psycopg.connect(dsn) as conn:
            (checkpoint,) = conn.execute("select last_event_id from ops.producer_state").fetchone()
        return SimpleNamespace(
            slept=clock.slept,
            published=[h["event_id"] for _, h in stream.logs["rc.raw"]],
            checkpoint=checkpoint,
        )

    yield go
    admin.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))
    admin.close()


def test_a_403_waits_with_capped_doubling_and_logs_the_status_each_time(run, capsys):
    requests = []

    def handler(request):
        requests.append(request)
        if len(requests) == 8:
            raise Stop
        return httpx.Response(403)

    got = run(handler)
    assert got.slept == [1, 2, 4, 8, 16, 32, 60]
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 7
    assert all("403" in line for line in lines)


def sse_blocks():
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    return [block.splitlines() for block in text.split("\n\n") if block.strip()]


def test_a_cut_after_the_next_id_line_resumes_from_a_published_id_only(run):
    clock = producer.time
    (_, id_a, data_a), (event_b, id_b, _) = sse_blocks()[:2]
    resumed = []

    def body():
        yield f"{event_b}\n{id_a}\n{data_a}\n\n{event_b}\n".encode()
        clock.now += 0.15
        yield f"{id_b}\n".encode()
        raise httpx.ReadError("cut")

    def handler(request):
        resumed.append(request.headers.get("Last-Event-ID"))
        if len(resumed) == 2:
            raise Stop
        return httpx.Response(200, content=body())

    got = run(handler)
    assert resumed == [SEEDED_ID, SEEDED_ID]
    assert (got.published, got.checkpoint) == ([], SEEDED_ID)

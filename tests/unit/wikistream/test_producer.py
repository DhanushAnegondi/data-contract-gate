import hashlib
import json
from pathlib import Path

from tests.fakes import FakeSchemaCache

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

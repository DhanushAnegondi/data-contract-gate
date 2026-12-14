import json
from pathlib import Path

import pytest
import yaml
from tests.fakes import FakeSchemaCache

from wikistream import producer, wire
from wikistream.rmq import Delivery
from wikistream.rules import load_rules
from wikistream.schemas import RegistryUnavailable
from wikistream.translate import dlq_messages, translate_batch, v2_messages

ROOT = Path(__file__).resolve().parents[3]
V1_SCHEMA = json.loads((ROOT / "contracts/wiki.recentchange/v1/schema.avsc").read_text())
V2_SCHEMA = json.loads((ROOT / "contracts/wiki.recentchange/v2/schema.avsc").read_text())
V2_RULES = load_rules(
    yaml.safe_load((ROOT / "contracts/wiki.recentchange/v2/contract.yaml").read_text())
)
V1_READER = wire.parse(V1_SCHEMA)
V2_READER = wire.parse(V2_SCHEMA)
OFFSETS = [40, 41, 43]
ROOT_OFFSETS = [100, 101, 103]


def fixture_records():
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    lines = [line[6:] for line in text.splitlines() if line.startswith("data: ")]
    return [producer.to_record(json.loads(line)) for line in lines[:3]]


def deliveries(recs, offsets=OFFSETS):
    return [
        Delivery(
            off,
            wire.encode(7, V1_READER, r),
            {
                "event_id": r["event_id"],
                "produced_at_ms": 1_797_211_960_000,
                "contract": "wiki-recentchange",
                "major": 1,
                "src_stream": "rc.raw",
                "src_offset": root,
                "validator": "abc1234",
                "replay": 0,
            },
            off + 1,
        )
        for r, off, root in zip(recs, offsets, ROOT_OFFSETS, strict=False)
    ]


def translate(batch):
    return translate_batch(
        batch, FakeSchemaCache({7: V1_SCHEMA}), V1_READER, 9, V2_READER, V2_RULES
    )


def test_three_fixture_records_translate_field_by_field():
    result = translate(deliveries(fixture_records()))
    assert result.dead == []
    decoded = [
        wire.decode(body, FakeSchemaCache({9: V2_SCHEMA}), V2_READER) for _, body in result.clean
    ]
    assert [d.offset for d, _ in result.clean] == [40, 41, 43]
    assert [sid for sid, _ in decoded] == [9, 9, 9]
    assert [rec for _, rec in decoded] == [
        {
            "event_id": "826b6b6d-e961-4dee-be22-944c7c048fbc",
            "wiki": "enwiki",
            "type": "categorize",
            "namespace": 14,
            "title": "Category:Pages with deprecated parameters",
            "editor": "editor-1",
            "bot": True,
            "minor": None,
            "event_ts": 1797211900000,
            "length_old": None,
            "length_new": None,
        },
        {
            "event_id": "b43c079d-ec33-4cc0-b757-649e9254b9eb",
            "wiki": "commonswiki",
            "type": "edit",
            "namespace": 6,
            "title": "File:Haymanota Abaw ou la Foi des Pères. - btv1b525068816 (388 of 546).jpg",
            "editor": "editor-2",
            "bot": True,
            "minor": True,
            "event_ts": 1797211900000,
            "length_old": 4199,
            "length_new": 4195,
        },
        {
            "event_id": "d4330314-d0bb-4ca7-a1ea-2c4509b75b86",
            "wiki": "commonswiki",
            "type": "edit",
            "namespace": 6,
            "title": "File:IranIsfahanPferd.jpg",
            "editor": "editor-3",
            "bot": True,
            "minor": False,
            "event_ts": 1797211901000,
            "length_old": 4372,
            "length_new": 6396,
        },
    ]
    assert all(type(rec["event_ts"]) is int for _, rec in decoded)


def test_null_user_becomes_null_editor():
    rec = fixture_records()[0] | {"user": None}
    result = translate(deliveries([rec]))
    _, out = wire.decode(result.clean[0][1], FakeSchemaCache({9: V2_SCHEMA}), V2_READER)
    assert out["editor"] is None


def test_v2_message_headers_keep_root_offset_and_name_the_input():
    result = translate(deliveries(fixture_records()))
    (body, headers), *_ = v2_messages(result.clean, "rc.clean")
    assert body == result.clean[0][1]
    assert headers == {
        "event_id": "826b6b6d-e961-4dee-be22-944c7c048fbc",
        "produced_at_ms": 1_797_211_960_000,
        "contract": "wiki-recentchange",
        "major": 2,
        "src_stream": "rc.raw",
        "src_offset": 100,
        "validator": "abc1234",
        "replay": 0,
        "translated_from": "rc.clean:40",
    }
    assert [h["src_offset"] for _, h in v2_messages(result.clean, "rc.clean")] == ROOT_OFFSETS


def test_t01_failure_goes_to_dlq_with_translator_key_and_root_offset():
    good, bad, junk = fixture_records()[0], fixture_records()[1] | {"timestamp": 0}, b"\x01junk"
    batch = deliveries([good, bad], [40, 41]) + [
        Delivery(43, junk, {"produced_at_ms": 1, "src_offset": 103}, 44)
    ]
    result = translate(batch)
    assert [d.offset for d, _ in result.clean] == [40]
    assert [(x.delivery.offset, x.rule_id, x.schema_id) for x in result.dead] == [
        (41, "T01", 7),
        (43, "T01", -1),
    ]
    assert result.dead[0].error.startswith("R006 event_ts=0")
    messages = dlq_messages(result.dead, "rc.clean", 5_000)
    assert [body for body, _ in messages] == [batch[1].body, junk]
    first = messages[0][1]
    assert first["dlq_key"] == "translator:rc.clean:41"
    assert (first["stage"], first["input_stream"], first["input_offset"]) == (
        "translator",
        "rc.clean",
        41,
    )
    assert first["src_offset"] == 101
    assert first["rule_id"] == "T01"
    assert first["translated_from"] == "rc.clean:41"
    assert (first["schema_id"], first["failed_at_ms"]) == (7, 5_000)
    assert messages[1][1]["dlq_key"] == "translator:rc.clean:43"
    assert messages[1][1]["src_offset"] == 103


def test_registry_outage_raises_instead_of_dead_lettering():
    cache = FakeSchemaCache({7: V1_SCHEMA})
    cache.down = True
    with pytest.raises(RegistryUnavailable):
        translate_batch(deliveries(fixture_records()), cache, V1_READER, 9, V2_READER, V2_RULES)


def test_future_and_too_late_events_fail_the_v2_produced_rules():
    base = fixture_records()[0]
    produced = 1_797_211_960
    future = base | {"timestamp": produced + 301}
    late = base | {"timestamp": produced - 86_401}
    result = translate(deliveries([base, future, late], [40, 41, 42]))
    assert [d.offset for d, _ in result.clean] == [40]
    assert [(x.delivery.offset, x.rule_id) for x in result.dead] == [(41, "T01"), (42, "T01")]
    assert [x.error.split()[0] for x in result.dead] == ["R007", "R008"]

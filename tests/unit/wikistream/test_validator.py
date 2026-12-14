import json
from pathlib import Path

import pytest
import yaml
from tests.fakes import FakeSchemaCache

from wikistream import producer, wire
from wikistream.rmq import Delivery
from wikistream.rules import load_rules
from wikistream.schemas import RegistryUnavailable
from wikistream.validator import Breaker, counted, validate_batch

ROOT = Path(__file__).resolve().parents[3]
V1 = ROOT / "contracts/wiki.recentchange/v1"
SCHEMA = json.loads((V1 / "schema.avsc").read_text())
RULES = load_rules(yaml.safe_load((V1 / "contract.yaml").read_text()))
READER = wire.parse(SCHEMA)
P = 1_797_211_960_000


def records():
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    lines = [line[6:] for line in text.splitlines() if line.startswith("data: ")]
    return [producer.to_record(json.loads(line)) for line in lines]


def deliveries(recs, start=0, produced=None):
    return [
        Delivery(
            start + i,
            wire.encode(7, READER, r),
            {"event_id": r["event_id"], "produced_at_ms": produced or r["timestamp"] * 1000 + 2000},
            start + i + 1,
        )
        for i, r in enumerate(recs)
    ]


def as_ms(rec):
    return rec | {"timestamp": rec["timestamp"] * 1000}


def test_validate_batch_splits_clean_and_dead_with_rule_and_schema_id():
    recs = records()[:11]
    recs[10] = as_ms(recs[10])
    batch = deliveries(recs, produced=P) + [
        Delivery(11, b"\x01junk", {"produced_at_ms": P}, 12),
        Delivery(12, b"\x00\x00\x00\x00\x63\x02", {"produced_at_ms": P}, 13),
        Delivery(13, b"\x00\x00\x00\x00\x07\x02", {"produced_at_ms": P}, 14),
    ]
    result = validate_batch(batch, FakeSchemaCache({7: SCHEMA}), READER, RULES)
    assert [d.offset for d in result.clean] == list(range(10))
    assert [(x.delivery.offset, x.rule_id, x.schema_id) for x in result.dead] == [
        (10, "R006", 7),
        (11, "D01", -1),
        (12, "D02", 99),
        (13, "D03", 7),
    ]


def test_registry_outage_raises_instead_of_dead_lettering():
    cache = FakeSchemaCache({7: SCHEMA})
    cache.down = True
    with pytest.raises(RegistryUnavailable):
        validate_batch(deliveries(records()[:1]), cache, READER, RULES)


def test_breaker_needs_min_records_and_a_rate_strictly_above_the_cap():
    b = Breaker(0.05, 300, 500)
    assert b.add(0, 400, 400) is False
    assert b.add(1, 100, 0) is True
    assert Breaker(0.05, 300, 500).add(0, 1000, 50) is False
    assert Breaker(0.05, 300, 500).add(0, 1000, 51) is True


def test_breaker_forgets_batches_older_than_the_window():
    b = Breaker(0.05, 300, 500)
    assert b.add(0, 450, 450) is False
    assert b.add(301, 100, 0) is False


def test_recorded_log_passes_and_a_30_percent_broken_copy_trips():
    recs = records() * 3
    broken = [as_ms(r) if i % 10 < 3 else r for i, r in enumerate(recs)]
    cache = FakeSchemaCache({7: SCHEMA})
    clean_run = validate_batch(deliveries(recs), cache, READER, RULES)
    broken_run = validate_batch(deliveries(broken), cache, READER, RULES)
    assert (len(clean_run.dead), len(broken_run.dead)) == (0, 180)
    assert Breaker(0.05, 300, 500).add(0, *counted(clean_run, -1)) is False
    assert Breaker(0.05, 300, 500).add(0, *counted(broken_run, -1)) is True


def test_suppressed_backlog_never_enters_the_window_and_a_straddling_batch_is_split():
    good = records()[0]
    recs = [as_ms(good)] * 10_000 + [good] * 1_000
    batches = [deliveries(recs[s : s + 1000], s) for s in range(500, 11_000, 1000)]
    cache = FakeSchemaCache({7: SCHEMA})
    first = validate_batch(deliveries(recs[:500]), cache, READER, RULES)
    assert Breaker(0.05, 300, 500).add(0, *counted(first, -1)) is True
    b = Breaker(0.05, 300, 500)
    tripped, straddle = False, None
    for i, batch in enumerate(batches):
        result = validate_batch(batch, cache, READER, RULES)
        straddle = counted(result, 9_999) if batch[0].offset == 9_500 else straddle
        tripped = b.add(i, *counted(result, 9_999)) or tripped
    assert straddle == (500, 0)
    assert tripped is False


def test_a_record_without_an_int_produced_at_header_is_dead_lettered_as_d04():
    first, second, third = deliveries(records()[:3])
    batch = [
        first,
        Delivery(1, second.body, {"event_id": "x"}, 2),
        Delivery(2, third.body, {"produced_at_ms": "soon"}, 3),
    ]
    result = validate_batch(batch, FakeSchemaCache({7: SCHEMA}), READER, RULES)
    assert [d.offset for d in result.clean] == [0]
    assert [(x.delivery.offset, x.rule_id, x.schema_id) for x in result.dead] == [
        (1, "D04", 7),
        (2, "D04", 7),
    ]

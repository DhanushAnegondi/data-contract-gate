import pytest
from tests.fakes import FakeSchemaCache

from wikistream import wire
from wikistream.schemas import UnknownSchemaId

V1 = {
    "type": "record",
    "name": "R",
    "fields": [
        {"name": "a", "type": "long"},
        {"name": "b", "type": ["null", "string"], "default": None},
    ],
}
READER_WITHOUT_B = {"type": "record", "name": "R", "fields": [{"name": "a", "type": "long"}]}
READER_A_STRING = {"type": "record", "name": "R", "fields": [{"name": "a", "type": "string"}]}
TS = {
    "type": "record",
    "name": "T",
    "fields": [{"name": "event_ts", "type": {"type": "long", "logicalType": "timestamp-millis"}}],
}


def test_encode_writes_magic_byte_big_endian_id_then_avro_body():
    payload = wire.encode(258, wire.parse(V1), {"a": 1, "b": None})
    assert payload == b"\x00\x00\x00\x01\x02" + b"\x02\x00"


def test_split_returns_schema_id_and_body():
    assert wire.split(b"\x00\x00\x00\x00\x07xyz") == (7, b"xyz")


@pytest.mark.parametrize("payload", [b"", b"\x00\x00\x00\x01", b"\x01\x00\x00\x00\x07\x02\x00"])
def test_split_rejects_short_payload_or_bad_magic_byte(payload):
    with pytest.raises(wire.WireError):
        wire.split(payload)


def test_decode_reads_with_cached_writer_and_contract_reader():
    cache = FakeSchemaCache({7: V1})
    payload = wire.encode(7, wire.parse(V1), {"a": 5, "b": "x"})
    assert wire.decode(payload, cache, wire.parse(READER_WITHOUT_B)) == (7, {"a": 5})


def test_decode_unknown_schema_id_raises_unknown_schema_id():
    with pytest.raises(UnknownSchemaId):
        wire.decode(b"\x00\x00\x00\x00\x09\x02\x00", FakeSchemaCache({7: V1}), wire.parse(V1))


@pytest.mark.parametrize(
    "body, reader",
    [(b"\x02", V1), (b"\x02\x00\x00", V1), (b"\x02\x00", READER_A_STRING)],
    ids=["truncated", "trailing-bytes", "unresolvable-reader"],
)
def test_decode_failures_raise_decode_error_with_the_cause_chained(body, reader):
    with pytest.raises(wire.DecodeError) as err:
        wire.decode(b"\x00\x00\x00\x00\x07" + body, FakeSchemaCache({7: V1}), wire.parse(reader))
    assert err.value.__cause__ is not None or "trailing" in str(err.value)


def test_timestamp_millis_stays_int_milliseconds_through_encode_and_decode():
    schema = wire.parse(TS)
    payload = wire.encode(1, schema, {"event_ts": 1_797_211_900_123})
    assert wire.decode(payload, FakeSchemaCache({1: TS}), schema) == (
        1,
        {"event_ts": 1_797_211_900_123},
    )

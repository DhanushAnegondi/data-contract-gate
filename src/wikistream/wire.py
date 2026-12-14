from __future__ import annotations

import io
import struct
from typing import TYPE_CHECKING

from fastavro import parse_schema, schemaless_reader, schemaless_writer

if TYPE_CHECKING:
    from wikistream.schemas import SchemaCache

ParsedSchema = dict
PREFIX = struct.Struct(">bI")


class WireError(ValueError): ...


class DecodeError(ValueError): ...


def _without_ts_millis(node):
    if isinstance(node, list):
        return [_without_ts_millis(n) for n in node]
    if not isinstance(node, dict):
        return node
    out = {k: _without_ts_millis(v) for k, v in node.items()}
    if out.get("logicalType") == "timestamp-millis":
        del out["logicalType"]
    return out


def parse(schema: dict) -> ParsedSchema:
    return parse_schema(_without_ts_millis(schema))


def encode(schema_id: int, schema: ParsedSchema, record: dict) -> bytes:
    buf = io.BytesIO()
    buf.write(PREFIX.pack(0, schema_id))
    schemaless_writer(buf, schema, record)
    return buf.getvalue()


def split(payload: bytes) -> tuple[int, bytes]:
    if len(payload) < PREFIX.size or payload[0] != 0:
        raise WireError(f"not Confluent wire format: {payload[:5]!r} ({len(payload)} bytes)")
    return PREFIX.unpack_from(payload)[1], payload[PREFIX.size :]


def decode(payload: bytes, cache: SchemaCache, reader: ParsedSchema) -> tuple[int, dict]:
    schema_id, body = split(payload)
    writer = cache.by_id(schema_id)
    buf = io.BytesIO(body)
    try:
        record = schemaless_reader(buf, writer, reader)
    except Exception as e:
        raise DecodeError(f"schema {schema_id}: {type(e).__name__}: {e}") from e
    if buf.tell() != len(body):
        raise DecodeError(f"schema {schema_id}: {len(body) - buf.tell()} trailing bytes")
    return schema_id, record

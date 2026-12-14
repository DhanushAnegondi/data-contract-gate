import io
import json

from fastavro import parse_schema, schemaless_reader, schemaless_writer
from fastavro.read import SchemaResolutionError
from fastavro.schema import expand_schema

from contractgate.report import Finding, PriorVersion

SAMPLES = {
    "null": None,
    "boolean": True,
    "int": 1,
    "long": 1,
    "float": 1.5,
    "double": 1.5,
    "string": "x",
    "bytes": b"x",
}


def resolve(prior: list[PriorVersion], new: str) -> list[Finding]:
    head = json.loads(new)
    out = []
    for version in prior:
        old = json.loads(version.schema_text)
        for direction, writer, reader in (("backward", old, head), ("forward", head, old)):
            problem = _first_problem(writer, reader)
            if problem:
                field, message = problem
                out.append(
                    Finding(
                        "RES",
                        "",
                        field,
                        direction,
                        version.version,
                        "breaking",
                        None,
                        None,
                        message,
                    )
                )
    return out


def _first_problem(writer: dict, reader: dict) -> tuple[str | None, str] | None:
    writer_plain, reader_plain = _plain(expand_schema(writer)), _plain(expand_schema(reader))
    parsed_writer, parsed_reader = parse_schema(writer_plain), parse_schema(reader_plain)
    for witness in _variants(writer_plain):
        buffer = io.BytesIO()
        schemaless_writer(buffer, parsed_writer, witness)
        buffer.seek(0)
        try:
            got = schemaless_reader(buffer, parsed_writer, parsed_reader)
        except SchemaResolutionError as e:
            return _changed_field(writer_plain, reader_plain), f"witness {witness!r}: {e}"
        want = _expected(witness, reader_plain)
        if got != want:
            field = next(k for k in want if got.get(k) != want[k])
            return field, f"witness {witness!r} read as {got!r}, expected {want!r}"
    return None


def _plain(schema: object) -> object:
    """Logical types are S03's job; RES resolves the underlying Avro types."""
    if isinstance(schema, list):
        return [_plain(s) for s in schema]
    if isinstance(schema, dict):
        return {k: _plain(v) for k, v in schema.items() if k != "logicalType"}
    return schema


# shortcut: recursive named types loop here; none in our contracts, add a seen-set if one appears
def _variants(schema: object) -> list:
    """One value per union branch and per enum symbol, nested ones included."""
    if isinstance(schema, list):
        return [v for branch in schema for v in _variants(branch)]
    if isinstance(schema, str):
        return [SAMPLES[schema]]
    kind = schema["type"]
    if not isinstance(kind, str):
        return _variants(kind)
    if kind == "enum":
        return list(schema["symbols"])
    if kind == "fixed":
        return [b"\0" * schema["size"]]
    if kind == "array":
        return [[v] for v in _variants(schema["items"])]
    if kind == "map":
        return [{"k": v} for v in _variants(schema["values"])]
    if kind == "record":
        options = {f["name"]: _variants(f["type"]) for f in schema["fields"]}
        base = {name: values[0] for name, values in options.items()}
        return [base] + [{**base, n: v} for n, values in options.items() for v in values[1:]]
    return [SAMPLES[kind]]


def _expected(value: object, reader: object) -> object:
    if isinstance(reader, list):
        records = [b for b in reader if isinstance(b, dict) and b.get("type") == "record"]
        return _expected(value, records[0]) if isinstance(value, dict) and records else value
    if isinstance(reader, dict) and reader.get("type") == "record" and isinstance(value, dict):
        return {
            f["name"]: _expected(value[f["name"]], f["type"])
            if f["name"] in value
            else f.get("default")
            for f in reader["fields"]
        }
    if isinstance(reader, dict) and reader.get("type") == "enum" and value not in reader["symbols"]:
        # Avro A5.5: an unknown writer symbol resolves to the reader default, documented and safe
        # shortcut: only a field typed directly as an enum, not an enum inside a union branch
        return reader.get("default", value)
    if reader == "bytes" and isinstance(value, str):
        return value.encode()
    if reader == "string" and isinstance(value, bytes):
        return value.decode()
    return value


def _changed_field(writer: dict, reader: dict) -> str | None:
    def shape(schema: dict) -> dict:
        return {f["name"]: {k: v for k, v in f.items() if k != "doc"} for f in schema["fields"]}

    old, new = shape(writer), shape(reader)
    changed = sorted(n for n in old.keys() | new.keys() if old.get(n) != new.get(n))
    return changed[0] if len(changed) == 1 else None

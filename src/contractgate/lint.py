import argparse
import json
import re
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import fastavro
import jsonschema
import yaml
from fastavro.schema import SchemaParseException, UnknownType

from contractgate.git import blob
from contractgate.report import Finding, exit_code

FORMATS: dict[str, Literal["avro", "protobuf"]] = {".avsc": "avro", ".proto": "protobuf"}
MODES = {
    "NONE",
    "BACKWARD",
    "BACKWARD_TRANSITIVE",
    "FORWARD",
    "FORWARD_TRANSITIVE",
    "FULL",
    "FULL_TRANSITIVE",
}
ODCS_SCHEMA = Path(__file__).resolve().parents[2] / "schemas/odcs-json-schema-v3.2.0-20261029.json"
# shortcut: regex over message fields, not a protobuf parser; buf parses for real in check
PROTO_FIELD = re.compile(
    r"^\s*((?:optional\s+|repeated\s+)?(?:map<[^>]+>|[\w.]+))\s+(\w+)\s*=\s*\d+", re.M
)


def custom(contract: dict) -> dict:
    return {p["property"]: p.get("value") for p in contract.get("customProperties") or []}


def consumers_file(contract: dict) -> str:
    return custom(contract).get("consumersFile") or "consumers.yaml"


def schema_format(contract: dict) -> Literal["avro", "protobuf"]:
    return FORMATS[Path(custom(contract)["schemaFile"]).suffix]


def major(contract: dict) -> int | None:
    found = re.match(r"(\d+)\.", str(contract.get("version", "")))
    return int(found.group(1)) if found else None


def properties(contract: dict) -> dict[str, dict]:
    return {
        p["name"]: p for obj in contract.get("schema") or [] for p in obj.get("properties") or []
    }


def schema_fields(text: str, fmt: str) -> dict[str, object]:
    if fmt == "protobuf":
        body = _first_message(text)
        fields = {name: " ".join(kind.split()) for kind, name in PROTO_FIELD.findall(body)}
        if not fields:
            raise ValueError("no message fields found")
        return fields
    parsed = json.loads(text)
    fastavro.parse_schema(parsed)
    return {f["name"]: f["type"] for f in parsed["fields"]}


def _first_message(text: str) -> str:
    """Body of the first top-level message: the record the contract describes."""
    # shortcut: counts every brace, a "}" in a comment or string ends early; use buf if one appears
    start = re.search(r"\bmessage\s+\w+\s*\{", text)
    if not start:
        raise ValueError("no message found")
    depth, end = 1, start.end()
    while depth and end < len(text):
        depth += {"{": 1, "}": -1}.get(text[end], 0)
        end += 1
    return text[start.end() : end - 1]


def avro_type_name(t: object) -> object:
    if isinstance(t, list):
        return [avro_type_name(b) for b in t]
    if isinstance(t, dict):
        return avro_type_name(t["type"])
    return t


def lint(contract_dir: Path, odcs_schema: dict, base_contract: dict | None) -> list[Finding]:
    def finding(check: str, message: str, field: str | None = None, old=None, new=None) -> Finding:
        return Finding(
            check, cid, field, None, None, "lint", old, new, f"{contract_dir}: {message}"
        )

    cid = contract_dir.as_posix()
    try:
        contract = yaml.safe_load((contract_dir / "contract.yaml").read_text())
    except (OSError, yaml.YAMLError) as e:
        return [finding("L01", f"contract.yaml unreadable: {e}")]
    if not isinstance(contract, dict):
        return [finding("L01", "contract.yaml is not a mapping")]
    cid = str(contract.get("id", cid))
    validator = jsonschema.validators.validator_for(odcs_schema)(odcs_schema)
    errors = [
        finding("L02", f"/{'/'.join(map(str, e.absolute_path))}: {e.message}")
        for e in validator.iter_errors(contract)
    ]
    if errors:
        return errors
    props = custom(contract)
    missing = [k for k in ("registrySubject", "compatibility", "schemaFile") if not props.get(k)]
    if missing or props["compatibility"] not in MODES:
        return [finding("L03", f"customProperties missing {missing} or bad compatibility")]
    if Path(props["schemaFile"]).suffix not in FORMATS:
        return [finding("L04", f"schemaFile {props['schemaFile']} is not .avsc or .proto")]
    out = _identity(contract, contract_dir, base_contract, finding)
    try:
        fields = schema_fields(
            (contract_dir / props["schemaFile"]).read_text(), schema_format(contract)
        )
    except (OSError, ValueError, KeyError, TypeError, SchemaParseException, UnknownType) as e:
        return [*out, finding("L05", f"schema file {props['schemaFile']} does not parse: {e}")]
    out += _fields(contract, fields, schema_format(contract), finding)
    return out + _consumers(contract, contract_dir / consumers_file(contract), fields, finding)


def _identity(contract: dict, contract_dir: Path, base: dict | None, finding) -> list[Finding]:
    out = []
    if contract_dir.name != f"v{major(contract)}":
        out.append(
            finding(
                "L13",
                f"directory {contract_dir.name} does not match version {contract.get('version')}",
            )
        )
    rule_ids = Counter(
        q.get("id") for p in properties(contract).values() for q in p.get("quality") or []
    )
    out += [
        finding("L06", f"rule id {rid} used {n} times")
        for rid, n in rule_ids.items()
        if rid and n > 1
    ]
    if base is None:
        return out
    for key, read in (
        ("id", lambda c: c.get("id")),
        ("major", major),
        ("registrySubject", lambda c: custom(c).get("registrySubject")),
        ("format", lambda c: FORMATS.get(Path(custom(c).get("schemaFile", "")).suffix)),
    ):
        if read(base) != read(contract):
            out.append(
                finding(
                    "L11",
                    f"{key} is immutable for a contract dir",
                    None,
                    str(read(base)),
                    str(read(contract)),
                )
            )
    return out


def _fields(contract: dict, fields: dict[str, object], fmt: str, finding) -> list[Finding]:
    props = properties(contract)
    out = [
        finding("L07", f"property {n} is not in the schema", n)
        for n in sorted(props.keys() - fields.keys())
    ]
    out += [
        finding("L07", f"schema field {n} has no property", n)
        for n in sorted(fields.keys() - props.keys())
    ]
    for name in sorted(props.keys() & fields.keys()):
        prop, kind = props[name], fields[name]
        nullable = fmt == "avro" and (kind == "null" or (isinstance(kind, list) and "null" in kind))
        if fmt == "avro" and bool(prop.get("required")) == nullable:
            out.append(
                finding(
                    "L08", f"{name}: required={prop.get('required')} but nullable={nullable}", name
                )
            )
        physical = prop.get("physicalType")
        if physical is None:
            continue
        declared = json.loads(physical) if physical.startswith("[") else physical
        actual = avro_type_name(kind) if fmt == "avro" else kind
        if declared != actual:
            out.append(
                finding("L09", f"{name}: physicalType {physical} but schema has {actual}", name)
            )
    return out


def _consumers(contract: dict, path: Path, fields: dict[str, object], finding) -> list[Finding]:
    try:
        doc = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as e:
        return [finding("L10", f"{path.name} unreadable: {e}")]
    if not isinstance(doc, dict) or not isinstance(doc.get("consumers"), list):
        return [finding("L10", f"{path.name} has no consumers list")]
    out = []
    if doc.get("contract") != contract.get("id") or doc.get("major") != major(contract):
        out.append(
            finding(
                "L10", f"{path.name} names contract {doc.get('contract')} major {doc.get('major')}"
            )
        )
    for consumer in doc["consumers"]:
        if not all(consumer.get(k) for k in ("id", "owner", "contact")):
            out.append(finding("L10", f"consumer {consumer} lacks id, owner or contact"))
        out += [
            finding("L10", f"consumer {consumer.get('id')} reads unknown field {f}", f)
            for f in consumer.get("fields") or []
            if f not in fields
        ]
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="contractgate lint")
    parser.add_argument("--base", help="git ref whose contract.yaml is the immutability baseline")
    parser.add_argument("paths", nargs="*", type=Path)
    args = parser.parse_args(argv)
    odcs = json.loads(ODCS_SCHEMA.read_text())
    findings = []
    for contract_dir in args.paths or sorted(
        p.parent for p in Path("contracts").glob("*/v*/contract.yaml")
    ):
        base = None
        if args.base:
            text = blob(Path("."), args.base, contract_dir / "contract.yaml")
            base = yaml.safe_load(text) if text is not None else None
        findings += lint(contract_dir, odcs, base)
    for f in findings:
        print(f"{f.check} {f.message}")
    return exit_code(findings)

import json
import re
from collections.abc import Iterator, Sequence

from contractgate.lint import custom, properties, schema_format
from contractgate.report import Finding, PriorVersion

GUARANTEES = {
    "NONE": set(),
    "BACKWARD": {"backward"},
    "BACKWARD_TRANSITIVE": {"backward", "backward_all"},
    "FORWARD": {"forward"},
    "FORWARD_TRANSITIVE": {"forward", "forward_all"},
    "FULL": {"backward", "forward"},
    "FULL_TRANSITIVE": {"backward", "backward_all", "forward", "forward_all"},
}
RULE_SLAS = ("maxLateness",)
STRICTER_WHEN_LOWER = (
    "latency",
    "allowedLateness",
    "timeOfAvailability",
    "dlqTriage",
    "maxViolationRate",
    "warnViolationRate",
)
STRICTER_WHEN_HIGHER = ("retention",)
SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
RULE_WORDING = {"name", "description", "dimension"}

Raw = tuple[str, str | None, str | None, object, object, str]


def semantic_diff(old: PriorVersion, new: PriorVersion, consumers: dict) -> list[Finding]:
    avro = schema_format(old.contract) == schema_format(new.contract) == "avro"
    raw = [
        *_domain(old.contract, new.contract),
        *_key(old.contract, new.contract),
        *_units(old, new, avro),
        *(_defaults(old.schema_text, new.schema_text) if avro else []),
        *(_enum_symbols(old.schema_text, new.schema_text) if avro else []),
        *_promises(old.contract, new.contract),
        *_removed(old.contract, new.contract, consumers),
        *_mode(old.contract, new.contract),
    ]
    return [
        Finding(
            check,
            new.contract["id"],
            "breaking",
            message,
            field=field,
            direction=direction,
            baseline_version=old.version,
            old=_text(before),
            new=_text(after),
        )
        for check, field, direction, before, after, message in raw
    ]


def _text(value: object) -> str | None:
    return None if value is None else value if isinstance(value, str) else json.dumps(value)


def _rules(prop: dict | None) -> dict[str, dict]:
    return {
        q["id"]: {k: v for k, v in q.items() if k not in RULE_WORDING}
        for q in (prop or {}).get("quality") or []
    }


def _domain(old: dict, new: dict) -> Iterator[Raw]:
    old_props, new_props = properties(old), properties(new)
    for name in sorted(old_props.keys() | new_props.keys()):
        old_rules, new_rules = _rules(old_props.get(name)), _rules(new_props.get(name))
        for rule_id in sorted(old_rules.keys() | new_rules.keys()):
            before, after = old_rules.get(rule_id), new_rules.get(rule_id)
            if before == after:
                continue
            direction = "forward" if after is None else "backward" if before is None else "both"
            yield "S01", name, direction, before, after, f"rule {rule_id} on {name} changed"
        if name in old_props and name in new_props:
            before = bool(old_props[name].get("required"))
            after = bool(new_props[name].get("required"))
            if before != after:
                direction = "backward" if after else "forward"
                yield "S01", name, direction, before, after, f"{name} nullability changed"
    old_sla, new_sla = _slas(old), _slas(new)
    for prop in RULE_SLAS:
        if _amount(old_sla.get(prop)) != _amount(new_sla.get(prop)):
            yield (
                "S01",
                None,
                "both",
                old_sla.get(prop),
                new_sla.get(prop),
                f"SLA {prop} read by a rule changed",
            )


def _key(old: dict, new: dict) -> Iterator[Raw]:
    def key(contract: dict) -> list[str]:
        marked = [
            (p.get("primaryKeyPosition", 0), n)
            for n, p in properties(contract).items()
            if p.get("primaryKey")
        ]
        return [name for _, name in sorted(marked)]

    if key(old) != key(new):
        yield "S02", None, None, key(old), key(new), "key fields or their order changed"


def _avro_fields(text: str) -> dict[str, dict]:
    return {f["name"]: f for f in json.loads(text)["fields"]}


def _logical(avro_type: object, path: str) -> list[str]:
    """Every logicalType inside the type as `path: logicalType`; a named record adds its
    full name to the path, so union branches keep their identity."""
    if isinstance(avro_type, list):
        return sorted({pair for branch in avro_type for pair in _logical(branch, path)})
    if not isinstance(avro_type, dict):
        return []
    found = [f"{path}: {avro_type['logicalType']}"] if "logicalType" in avro_type else []
    children = [(avro_type["type"], path)] if isinstance(avro_type["type"], dict | list) else []
    children += [
        (avro_type[key], f"{path}/{key}") for key in ("items", "values") if key in avro_type
    ]
    if "fields" in avro_type:
        name = avro_type["name"]
        full = name if "." in name else ".".join(filter(None, [avro_type.get("namespace"), name]))
        children += [(f["type"], f"{path}/{full}/{f['name']}") for f in avro_type["fields"]]
    return sorted({*found, *(pair for child in children for pair in _logical(*child))})


def _units(old: PriorVersion, new: PriorVersion, avro: bool) -> Iterator[Raw]:
    old_props, new_props = properties(old.contract), properties(new.contract)
    for name in sorted(old_props.keys() & new_props.keys()):
        for label, read in (
            ("logicalType", lambda p: p.get("logicalType")),
            ("unit", lambda p: custom(p).get("unit")),
        ):
            before, after = read(old_props[name]), read(new_props[name])
            if before != after:
                yield "S03", name, None, before, after, f"{name} {label} changed"
    if not avro:
        return
    old_fields, new_fields = _avro_fields(old.schema_text), _avro_fields(new.schema_text)
    for name in sorted(old_fields.keys() & new_fields.keys()):
        before = _logical(old_fields[name]["type"], name)
        after = _logical(new_fields[name]["type"], name)
        if before != after:
            yield "S03", name, None, before, after, f"{name} Avro logicalType changed"


def _defaults(old_text: str, new_text: str) -> Iterator[Raw]:
    old_fields, new_fields = _avro_fields(old_text), _avro_fields(new_text)
    for name in sorted(old_fields.keys() & new_fields.keys()):
        before = ("default" in old_fields[name], old_fields[name].get("default"))
        after = ("default" in new_fields[name], new_fields[name].get("default"))
        if before != after:
            yield (
                "S04",
                name,
                None,
                before[1],
                after[1],
                f"{name} Avro default added, changed or removed",
            )


def _enum_symbols(old_text: str, new_text: str) -> Iterator[Raw]:
    # shortcut: direct enum fields only; a ["null", enum] removal is caught by RES instead
    def symbols(field: dict) -> set[str]:
        kind = field["type"]
        return (
            set(kind["symbols"]) if isinstance(kind, dict) and kind.get("type") == "enum" else set()
        )

    old_fields, new_fields = _avro_fields(old_text), _avro_fields(new_text)
    for name in sorted(old_fields.keys() & new_fields.keys()):
        removed = sorted(symbols(old_fields[name]) - symbols(new_fields[name]))
        if removed and symbols(new_fields[name]):
            yield "S01", name, "backward", removed, None, f"{name} enum symbols removed: {removed}"


def _slas(contract: dict) -> dict[str, dict]:
    return {s["property"]: s for s in contract.get("slaProperties") or []}


def _amount(sla: dict | None) -> float | None:
    if sla is None:
        return None
    value = sla["value"]
    relative = re.fullmatch(r"H\+(\d+(?:\.\d+)?)([smhd])", str(value))
    if relative:
        return float(relative.group(1)) * SECONDS[relative.group(2)]
    return float(value) * SECONDS.get(sla.get("unit"), 1)


def _promises(old: dict, new: dict) -> Iterator[Raw]:
    old_sla, new_sla = _slas(old), _slas(new)
    for prop in (*STRICTER_WHEN_LOWER, *STRICTER_WHEN_HIGHER):
        before, after = _amount(old_sla.get(prop)), _amount(new_sla.get(prop))
        if before is None:
            continue
        loosened = after is None or (
            after > before if prop in STRICTER_WHEN_LOWER else after < before
        )
        if loosened:
            yield (
                "S05",
                None,
                None,
                old_sla[prop],
                new_sla.get(prop),
                f"promise SLA {prop} loosened",
            )


def _removed(old: dict, new: dict, consumers: dict) -> Iterator[Raw]:
    for name in sorted(properties(old).keys() - properties(new).keys()):
        readers = sorted(
            c["id"] for c in consumers.get("consumers") or [] if name in c.get("fields") or []
        )
        if readers:
            yield (
                "S06",
                name,
                None,
                name,
                None,
                f"{name} removed or renamed; read by {', '.join(readers)}",
            )


def _mode(old: dict, new: dict) -> Iterator[Raw]:
    before, after = custom(old)["compatibility"], custom(new)["compatibility"]
    if not GUARANTEES[before] <= GUARANTEES[after]:
        yield "S07", None, None, before, after, f"compatibility downgraded from {before} to {after}"


def affected(findings: Sequence[Finding], base_consumers: dict, head_consumers: dict) -> list[dict]:
    base = base_consumers.get("consumers") or []
    known = {c["id"] for c in base}
    everyone = base + [c for c in head_consumers.get("consumers") or [] if c["id"] not in known]
    breaking = [f for f in findings if f.failure_class == "breaking"]
    rows = []
    for consumer in everyone:
        reads = consumer.get("fields") or []
        reasons = {_reason(f, reads) for f in breaking} - {None}
        if not reasons:
            continue
        rows.append(
            {
                "id": consumer["id"],
                "owner": consumer.get("owner"),
                "contact": consumer.get("contact"),
                "fields_hit": sorted({f.field for f in breaking if f.field in reads}),
                "reason": next(r for r in ("whole_record", "no_field", "field") if r in reasons),
            }
        )
    return rows


def _reason(finding: Finding, reads: list[str]) -> str | None:
    if finding.check == "S01" and finding.direction in ("backward", "both"):
        return "whole_record"
    if finding.field is None:
        return "no_field"
    return "field" if finding.field in reads else None

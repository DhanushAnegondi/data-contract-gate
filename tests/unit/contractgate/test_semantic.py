import copy
import json

import pytest
import yaml
from gate_helpers import V1_DIR

from contractgate.report import Finding, PriorVersion
from contractgate.semantic import affected, semantic_diff

OLD = yaml.safe_load((V1_DIR / "contract.yaml").read_text())
SCHEMA = json.loads((V1_DIR / "schema.avsc").read_text())
CONSUMERS = yaml.safe_load((V1_DIR / "consumers.yaml").read_text())
ALL = {c["id"] for c in CONSUMERS["consumers"]}


def prop(contract: dict, name: str) -> dict:
    return next(p for p in contract["schema"][0]["properties"] if p["name"] == name)


def field(schema: dict, name: str) -> dict:
    return next(f for f in schema["fields"] if f["name"] == name)


def sla(contract: dict, name: str) -> dict:
    return next(s for s in contract["slaProperties"] if s["property"] == name)


def custom_set(contract: dict, key: str, value: str) -> None:
    next(p for p in contract["customProperties"] if p["property"] == key)["value"] = value


def diff(edit_contract=None, edit_schema=None, consumers=CONSUMERS, old=OLD) -> set[tuple]:
    new, schema = copy.deepcopy(old), copy.deepcopy(SCHEMA)
    if edit_contract:
        edit_contract(new)
    if edit_schema:
        edit_schema(schema)
    findings = semantic_diff(
        PriorVersion(1, "a" * 40, json.dumps(SCHEMA), old),
        PriorVersion(2, "b" * 40, json.dumps(schema), new),
        consumers,
    )
    assert all(f.baseline_version == 1 and f.failure_class == "breaking" for f in findings)
    return {(f.check, f.field, f.direction) for f in findings}


def add_optional_user2(c: dict) -> None:
    c["schema"][0]["properties"].append(
        {"name": "user2", "logicalType": "string", "physicalType": '["null","string"]'}
    )


def test_safe_edits_raise_nothing():
    def edit(c):
        c["description"]["purpose"] = "reworded"
        c["tags"] = ["wiki"]
        c["team"]["members"].append({"username": "someone", "role": "member"})
        add_optional_user2(c)

    def edit_schema(s):
        s["fields"].append({"name": "user2", "type": ["null", "string"], "default": None})

    assert diff(edit, edit_schema) == set()


@pytest.mark.parametrize(
    ("edit", "expected"),
    [
        (
            lambda c: prop(c, "namespace")["quality"][0]["implementation"].update(
                value=[-2, 40000]
            ),
            {("S01", "namespace", "both")},
        ),
        (lambda c: prop(c, "type").pop("quality"), {("S01", "type", "forward")}),
        (lambda c: prop(c, "bot").update(required=False), {("S01", "bot", "forward")}),
        (lambda c: prop(c, "minor").update(required=True), {("S01", "minor", "backward")}),
        (lambda c: sla(c, "maxLateness").update(value=48), {("S01", None, "both")}),
        (lambda c: sla(c, "latency").update(value=10), {("S05", None, None)}),
        (lambda c: sla(c, "retention").update(value=3), {("S05", None, None)}),
        (lambda c: sla(c, "latency").update(value=3), set()),
        (lambda c: custom_set(c, "compatibility", "FULL"), {("S07", None, None)}),
        (
            lambda c: prop(c, "timestamp")["customProperties"][0].update(value="ms"),
            {("S03", "timestamp", None)},
        ),
    ],
)
def test_contract_edits(edit, expected):
    assert diff(edit) == expected


def test_key_change_is_s02():
    def edit(c):
        prop(c, "event_id").update(primaryKey=False)
        prop(c, "wiki").update(primaryKey=True, primaryKeyPosition=1)

    assert diff(edit) == {("S02", None, None)}


def test_avro_logical_type_change_is_s03():
    def edit_schema(s):
        field(s, "timestamp")["type"] = {"type": "long", "logicalType": "timestamp-millis"}

    assert diff(edit_schema=edit_schema) == {("S03", "timestamp", None)}


def test_default_removed_is_s04():
    assert diff(edit_schema=lambda s: field(s, "length_old").pop("default")) == {
        ("S04", "length_old", None)
    }


def drop_title(c: dict) -> None:
    c["schema"][0]["properties"].remove(prop(c, "title"))


def drop_title_field(s: dict) -> None:
    s["fields"].remove(field(s, "title"))


def test_removed_field_a_consumer_reads_is_s06():
    assert diff(drop_title, drop_title_field) == {
        ("S01", "title", "forward"),
        ("S06", "title", None),
    }


def test_removed_field_nobody_reads_is_not_s06():
    found = diff(drop_title, drop_title_field, consumers={"consumers": []})
    assert found == {("S01", "title", "forward")}


def test_compatibility_upgrade_is_safe():
    old = copy.deepcopy(OLD)
    custom_set(old, "compatibility", "FULL")
    assert diff(lambda c: custom_set(c, "compatibility", "FULL_TRANSITIVE"), old=old) == set()


def finding(check: str, field: str | None, direction=None, cls="breaking") -> Finding:
    return Finding(
        check, "wiki-recentchange", cls, "m", field=field, direction=direction, baseline_version=1
    )


def test_field_finding_hits_only_its_readers():
    rows = affected([finding("RES", "title", "forward")], CONSUMERS, CONSUMERS)
    assert rows == [
        {
            "id": "translator-v2",
            "owner": "wiki-ingest",
            "contact": "wiki-ingest-oncall",
            "fields_hit": ["title"],
            "reason": "field",
        }
    ]


def test_tightening_hits_every_consumer_as_whole_record():
    rows = affected([finding("S01", "namespace", "backward")], CONSUMERS, CONSUMERS)
    assert {r["id"] for r in rows} == ALL
    assert {r["reason"] for r in rows} == {"whole_record"}


def test_finding_without_field_hits_every_consumer():
    rows = affected([finding("REG", None)], CONSUMERS, CONSUMERS)
    assert {(r["id"], r["reason"]) for r in rows} == {(i, "no_field") for i in ALL}


def test_consumers_are_base_union_head_additions():
    head = copy.deepcopy(CONSUMERS)
    head["consumers"] = [c for c in head["consumers"] if c["id"] != "lander"]
    head["consumers"].append(
        {"id": "new-reader", "owner": "o", "contact": "c", "fields": ["title"]}
    )
    rows = affected([finding("RES", "title", "forward")], CONSUMERS, head)
    assert {r["id"] for r in rows} == {"translator-v2", "new-reader"}
    rows = affected([finding("REG", None)], CONSUMERS, head)
    assert {r["id"] for r in rows} == ALL | {"new-reader"}


def test_lint_findings_affect_nobody():
    assert affected([finding("L02", None, cls="lint")], CONSUMERS, CONSUMERS) == []


def enum_diff(old_symbols: list[str], new_symbols: list[str]) -> set[tuple]:
    def with_enum(symbols: list[str]) -> str:
        schema = copy.deepcopy(SCHEMA)
        enum = {"type": "enum", "name": "Kind", "symbols": symbols, "default": "EDIT"}
        schema["fields"].append({"name": "change_kind", "type": enum, "default": "EDIT"})
        return json.dumps(schema)

    findings = semantic_diff(
        PriorVersion(1, "a" * 40, with_enum(old_symbols), OLD),
        PriorVersion(2, "b" * 40, with_enum(new_symbols), OLD),
        CONSUMERS,
    )
    return {(f.check, f.field, f.direction) for f in findings}


def test_removed_enum_symbol_narrows_the_domain():
    assert enum_diff(["EDIT", "NEW", "LOG"], ["EDIT", "NEW"]) == {
        ("S01", "change_kind", "backward")
    }


def test_added_enum_symbol_is_safe():
    assert enum_diff(["EDIT", "NEW"], ["EDIT", "NEW", "LOG"]) == set()


MILLIS = {"type": "long", "logicalType": "timestamp-millis"}
MICROS = {"type": "long", "logicalType": "timestamp-micros"}


@pytest.mark.parametrize(
    "wrap",
    [
        lambda t: {"type": "array", "items": t},
        lambda t: {"type": "map", "values": t},
        lambda t: ["null", {"type": "array", "items": t}],
        lambda t: {"type": "record", "name": "Inner", "fields": [{"name": "at", "type": t}]},
    ],
    ids=["array-items", "map-values", "union-branch", "nested-record"],
)
def test_nested_avro_logical_type_change_is_s03(wrap):
    def version(n, inner):
        schema = {"type": "record", "name": "R", "fields": [{"name": "dates", "type": wrap(inner)}]}
        return PriorVersion(n, str(n) * 40, json.dumps(schema), OLD)

    found = semantic_diff(version(1, MILLIS), version(2, MICROS), CONSUMERS)
    assert {(f.check, f.field) for f in found} == {("S03", "dates")}


def test_swapped_logical_types_across_named_union_branches_is_s03():
    def version(n, a_time, b_time):
        branches = [
            {"type": "record", "name": name, "fields": [{"name": "time", "type": t}]}
            for name, t in (("EventA", a_time), ("EventB", b_time))
        ]
        schema = {"type": "record", "name": "R", "fields": [{"name": "event", "type": branches}]}
        return PriorVersion(n, str(n) * 40, json.dumps(schema), OLD)

    found = semantic_diff(version(1, MILLIS, MICROS), version(2, MICROS, MILLIS), CONSUMERS)
    assert {(f.check, f.field) for f in found} == {("S03", "event")}
    assert "event/EventA/time: timestamp-millis" in next(iter(found)).old

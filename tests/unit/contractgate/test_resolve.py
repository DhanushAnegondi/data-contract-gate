import json

from gate_helpers import record

from contractgate.report import PriorVersion
from contractgate.resolve import resolve

A = {"name": "a", "type": "int"}


def pv(version: int, schema: dict) -> PriorVersion:
    return PriorVersion(version, "0" * 40, json.dumps(schema), {})


def fired(prior: list[PriorVersion], head: dict) -> set[tuple]:
    return {(f.direction, f.baseline_version, f.field) for f in resolve(prior, json.dumps(head))}


def test_sol_case_fails_only_against_v1_in_both_directions():
    prior = [pv(1, record(A, {"name": "f", "type": "int", "default": 0})), pv(2, record(A))]
    head = record(A, {"name": "f", "type": "string", "default": ""})
    assert fired(prior, head) == {("backward", 1, "f"), ("forward", 1, "f")}


KIND = {"type": "enum", "name": "Kind", "symbols": ["EDIT", "NEW", "LOG"], "default": "EDIT"}


def kind(enum: dict) -> dict:
    return record({"name": "change_kind", "type": enum, "default": "EDIT"})


def test_enum_symbol_added_with_a_reader_default_is_documented_resolution():
    added = {**KIND, "symbols": [*KIND["symbols"], "CATEGORIZE"]}
    assert fired([pv(1, kind(KIND))], kind(added)) == set()


def test_enum_symbol_removed_is_left_to_the_semantic_diff():
    assert fired([pv(1, kind(KIND))], kind({**KIND, "symbols": ["EDIT", "NEW"]})) == set()


def test_enum_symbol_added_without_a_reader_default_breaks_old_readers():
    old = {k: v for k, v in KIND.items() if k != "default"}
    new = {**old, "symbols": [*old["symbols"], "CATEGORIZE"]}
    head = record({"name": "change_kind", "type": new})
    assert fired([pv(1, record({"name": "change_kind", "type": old}))], head) == {
        ("forward", 1, "change_kind")
    }


def test_new_union_branch_breaks_old_readers():
    old = {"name": "u", "type": ["null", "string"], "default": None}
    new = {"name": "u", "type": ["null", "string", "int"], "default": None}
    assert fired([pv(1, record(old))], record(new)) == {("forward", 1, "u")}


def test_int_to_long_breaks_old_readers():
    assert fired([pv(1, record(A))], record({"name": "a", "type": "long"})) == {("forward", 1, "a")}


def test_optional_field_with_default_resolves_both_ways():
    head = record(A, {"name": "b", "type": ["null", "string"], "default": None})
    assert fired([pv(1, record(A))], head) == set()

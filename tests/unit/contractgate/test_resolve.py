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


def test_enum_symbol_resolved_to_the_reader_default_is_breaking():
    old = {"type": "enum", "name": "E", "symbols": ["A", "B", "C"], "default": "A"}
    new = {**old, "symbols": ["A", "B"]}
    assert fired(
        [pv(1, record({"name": "e", "type": old}))], record({"name": "e", "type": new})
    ) == {("backward", 1, "e")}


def test_new_union_branch_breaks_old_readers():
    old = {"name": "u", "type": ["null", "string"], "default": None}
    new = {"name": "u", "type": ["null", "string", "int"], "default": None}
    assert fired([pv(1, record(old))], record(new)) == {("forward", 1, "u")}


def test_int_to_long_breaks_old_readers():
    assert fired([pv(1, record(A))], record({"name": "a", "type": "long"})) == {("forward", 1, "a")}


def test_optional_field_with_default_resolves_both_ways():
    head = record(A, {"name": "b", "type": ["null", "string"], "default": None})
    assert fired([pv(1, record(A))], head) == set()

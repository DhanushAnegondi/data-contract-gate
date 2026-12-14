import json

from gate_helpers import REGISTRY_URL, record, subject

from contractgate.registry import registry_check
from contractgate.report import PriorVersion

A = {"name": "a", "type": "int"}


def pv(version: int, schema: dict) -> PriorVersion:
    return PriorVersion(version, "0" * 40, json.dumps(schema), {})


TRAP = [
    pv(1, record(A)),
    pv(2, record(A, {"name": "b", "type": "string", "default": "x"})),
]
TRAP_HEAD = json.dumps(record(A, {"name": "b", "type": "string"}))


def test_three_version_trap_is_breaking_under_full_transitive(cleanup_subjects):
    name = subject("trap")
    cleanup_subjects.append(name)
    findings = registry_check(REGISTRY_URL, name, "FULL_TRANSITIVE", TRAP, TRAP_HEAD)
    assert findings
    assert {(f.check, f.field, f.failure_class) for f in findings} == {("REG", "b", "breaking")}


def test_three_version_trap_passes_under_plain_full(cleanup_subjects):
    name = subject("trapfull")
    cleanup_subjects.append(name)
    assert registry_check(REGISTRY_URL, name, "FULL", TRAP, TRAP_HEAD) == []


def test_sol_case_readded_as_string_is_breaking(cleanup_subjects):
    name = subject("sol")
    cleanup_subjects.append(name)
    prior = [
        pv(1, record(A, {"name": "f", "type": "int", "default": 0})),
        pv(2, record(A)),
    ]
    head = json.dumps(record(A, {"name": "f", "type": "string", "default": ""}))
    findings = registry_check(REGISTRY_URL, name, "FULL_TRANSITIVE", prior, head)
    assert findings
    assert {f.field for f in findings} == {"f"}


def test_optional_field_with_default_is_compatible(cleanup_subjects):
    name = subject("safe")
    cleanup_subjects.append(name)
    head = json.dumps(record(A, {"name": "b", "type": ["null", "string"], "default": None}))
    assert registry_check(REGISTRY_URL, name, "FULL_TRANSITIVE", [pv(1, record(A))], head) == []

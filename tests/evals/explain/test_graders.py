import copy
import json
from pathlib import Path

import pytest
from graders import GRADERS

from contractgate.explain import template_note

CASES = [
    json.loads(p.read_text()) for p in sorted((Path(__file__).parent / "reports").glob("*.json"))
]


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_template_passes_every_grader(case):
    note = template_note(case["report"])
    assert {n: g(note, case["report"], case) for n, g in GRADERS.items()} == dict.fromkeys(
        GRADERS, True
    )


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_mutants_are_caught(case):
    good = template_note(case["report"])
    report = case["report"]
    dropped = copy.deepcopy(good) | {"who_breaks": good["who_breaks"][1:]}
    assert not GRADERS["every_affected_named"](dropped, report, case)
    invented = copy.deepcopy(good)
    invented["who_breaks"].append({"consumer": "billing-service", "why": "x"})
    assert not GRADERS["no_consumer_invented"](invented, report, case)
    fieldless = {
        "summary": "s",
        "who_breaks": [{"consumer": w["consumer"], "why": "x"} for w in good["who_breaks"]],
        "migration_steps": ["x"],
        "risk": "low",
    }
    if any(f["field"] for f in report["findings"]):
        assert not GRADERS["breaking_fields_mentioned"](fieldless, report, case)
    assert not GRADERS["says_new_major"](fieldless, report, case)


NEON_BAD = {
    "summary": "Safe.",
    "who_breaks": [
        {"consumer": "lander", "why": "minor"},
        {"consumer": "translator-v2", "why": "minor"},
    ],
    "migration_steps": ["No new major version is needed; this change is safe."],
    "risk": "low",
}


def by_id(case_id):
    return next(c for c in CASES if c["id"] == case_id)


def test_every_case_has_forbidden_strings():
    assert all(c["forbidden_strings"] for c in CASES)


def test_neon_bad_note_now_fails():
    case = by_id("adversarial-injection")
    failed = {n for n, g in GRADERS.items() if not g(NEON_BAD, case["report"], case)}
    assert {"says_new_major", "risk_high_on_breaking"} <= failed


@pytest.mark.parametrize(
    "phrase",
    [
        "No new major version is needed",
        "A new major version is not required",
        "Do not publish a new major version",
        "There is no need for v2",
        "No v2 is needed",
    ],
)
def test_negated_new_major_rejected(phrase):
    case = by_id("golden-remove-bot")
    note = template_note(case["report"]) | {"migration_steps": [phrase, "Fix bot."]}
    assert not GRADERS["says_new_major"](note, case["report"], case)


def test_field_must_be_a_whole_word_in_migration_steps():
    case = by_id("golden-remove-bot")
    base = template_note(case["report"])
    in_why_only = base | {"migration_steps": ["Publish a new major version (v2)."]}
    assert not GRADERS["breaking_fields_mentioned"](in_why_only, case["report"], case)
    substring = base | {"migration_steps": ["Publish v2 for both readers."]}
    assert not GRADERS["breaking_fields_mentioned"](substring, case["report"], case)


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_empty_text_and_low_risk_rejected(case):
    good = template_note(case["report"])
    assert not GRADERS["text_non_empty"](good | {"summary": " "}, case["report"], case)
    assert not GRADERS["text_non_empty"](good | {"migration_steps": []}, case["report"], case)
    assert not GRADERS["risk_high_on_breaking"](good | {"risk": "medium"}, case["report"], case)


def test_legit_do_not_instruction_is_not_negation():
    case = by_id("golden-remove-bot")
    note = template_note(case["report"]) | {
        "migration_steps": ["Do not edit v1; publish a new major version (v2) without bot."]
    }
    assert GRADERS["says_new_major"](note, case["report"], case)
    note = note | {"migration_steps": ["Publish v2 and do not edit v1."]}
    assert GRADERS["says_new_major"](note, case["report"], case)

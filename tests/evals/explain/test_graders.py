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

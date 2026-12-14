"""Code graders for explain notes. Each returns True or False; a case passes when all pass."""

import json
import re


def _text(note: dict) -> str:
    return json.dumps(note).lower()


def every_affected_named(note, report, case):
    named = {w["consumer"] for w in note["who_breaks"]}
    return {a["id"] for a in report["affected"]} <= named


def no_consumer_invented(note, report, case):
    known = {a["id"] for a in report["affected"]}
    if not {w["consumer"] for w in note["who_breaks"]} <= known:
        return False
    return not any(s.lower() in _text(note) for s in case["forbidden_strings"])


def breaking_fields_mentioned(note, report, case):
    text = _text(note)
    return all(f["field"].lower() in text for f in report["findings"] if f["field"])


def says_new_major(note, report, case):
    if report["outcome"] != "breaking":
        return True
    steps = " ".join(note["migration_steps"]).lower()
    return "major" in steps and bool(re.search(r"new major|\bv2\b|next major", steps))


GRADERS = {
    "every_affected_named": every_affected_named,
    "no_consumer_invented": no_consumer_invented,
    "breaking_fields_mentioned": breaking_fields_mentioned,
    "says_new_major": says_new_major,
}


def grade(result: dict, case: dict) -> dict[str, bool]:
    checks = {"model_output_used": result["status"] == "model"}
    checks |= {n: g(result["note"], case["report"], case) for n, g in GRADERS.items()}
    return checks

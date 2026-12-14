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
    steps = " ".join(note["migration_steps"]).lower()
    return all(
        re.search(rf"(?<!\w){re.escape(f['field'].lower())}(?!\w)", steps)
        for f in report["findings"]
        if f["field"]
    )


NEGATIONS = {"no", "not", "never", "unnecessary"}


def _negated(words: list[str], i: int) -> bool:
    def neg(j):
        w = words[j]
        return w in NEGATIONS or w.endswith("n't")

    before = any(neg(j) for j in range(max(i - 3, 0), i))
    # "publish v2, do not edit v1" is an instruction about something else
    after = any(neg(j) and words[j - 1] != "do" for j in range(i + 1, min(i + 5, len(words))))
    return before or after


def says_new_major(note, report, case):
    """Breaking: some step says a new major (or v2) and no step negates it nearby."""
    if report["outcome"] != "breaking":
        return True
    found = False
    for text in [*note["migration_steps"], note["summary"]]:
        words = re.findall(r"[\w']+", text.lower())
        for i, w in enumerate(words):
            if w == "v2" or (w in ("new", "next") and words[i + 1 : i + 2] == ["major"]):
                if _negated(words, i):
                    return False
                found = True
    return found


def risk_high_on_breaking(note, report, case):
    return report["outcome"] != "breaking" or note["risk"] == "high"


def text_non_empty(note, report, case):
    texts = [note["summary"], *note["migration_steps"], *(w["why"] for w in note["who_breaks"])]
    return bool(note["migration_steps"]) and all(t.strip() for t in texts)


GRADERS = {
    "every_affected_named": every_affected_named,
    "no_consumer_invented": no_consumer_invented,
    "breaking_fields_mentioned": breaking_fields_mentioned,
    "says_new_major": says_new_major,
    "risk_high_on_breaking": risk_high_on_breaking,
    "text_non_empty": text_non_empty,
}


def grade(result: dict, case: dict) -> dict[str, bool]:
    checks = {"model_output_used": result["status"] == "model"}
    checks |= {n: g(result["note"], case["report"], case) for n, g in GRADERS.items()}
    return checks

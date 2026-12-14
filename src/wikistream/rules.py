from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

import pyarrow as pa
import pyarrow.compute as pc

Check = Literal[
    "min_length",
    "length_between",
    "regex",
    "in_set",
    "between",
    "not_null",
    "not_after_produced",
    "not_before_produced",
]
NULL_FAILS = {"not_null", "min_length"}


@dataclass(frozen=True, slots=True)
class Rule:
    id: str
    field: str
    check: Check
    value: object
    unit: str = "s"


def load_rules(contract: dict) -> list[Rule]:
    found = [
        Rule(
            q["id"],
            prop["name"],
            q["implementation"]["check"],
            q["implementation"]["value"],
            _unit(prop),
        )
        for table in contract["schema"]
        for prop in table["properties"]
        for q in prop.get("quality", [])
        if q.get("engine") == "dcg-validator"
    ]
    return sorted(found, key=lambda r: r.id)


def _unit(prop: dict) -> str:
    units = {c["property"]: c["value"] for c in prop.get("customProperties", [])}
    return "ms" if units.get("unit") == "ms" else "s"


def _passes(col: pa.ChunkedArray, produced_ms: pa.Array, rule: Rule) -> pa.Array:
    v = rule.value
    per_unit = 1000.0 if rule.unit == "s" else 1.0
    match rule.check:
        case "not_null":
            ok = pc.is_valid(col)
        case "min_length":
            ok = pc.greater_equal(pc.utf8_length(col), v)
        case "length_between":
            n = pc.utf8_length(col)
            ok = pc.and_(pc.greater_equal(n, v[0]), pc.less_equal(n, v[1]))
        case "regex":
            ok = pc.match_substring_regex(col, v)
        case "in_set":
            ok = pc.is_in(col, value_set=pa.array(v))
        case "between":
            ok = pc.and_(pc.greater_equal(col, v[0]), pc.less_equal(col, v[1]))
        case "not_after_produced":
            ok = pc.less_equal(
                pc.cast(col, pa.float64()), pc.divide(pc.add(produced_ms, v * 1000.0), per_unit)
            )
        case "not_before_produced":
            ok = pc.greater_equal(
                pc.cast(col, pa.float64()),
                pc.divide(pc.subtract(produced_ms, v * 1000.0), per_unit),
            )
    return pc.fill_null(ok, rule.check not in NULL_FAILS)


def evaluate(
    rows: list[dict], produced_at_ms: list[int], rules: Sequence[Rule]
) -> list[str | None]:
    verdicts: list[str | None] = [None] * len(rows)
    if not rows:
        return verdicts
    table = pa.Table.from_pylist(rows)
    produced = pa.array(produced_at_ms, pa.float64())
    for rule in sorted(rules, key=lambda r: r.id):
        col = table[rule.field]
        if pa.types.is_null(col.type):
            failed = range(len(rows)) if rule.check in NULL_FAILS else ()
        else:
            failed = pc.indices_nonzero(pc.invert(_passes(col, produced, rule))).to_pylist()
        for i in failed:
            verdicts[i] = verdicts[i] or rule.id
    return verdicts

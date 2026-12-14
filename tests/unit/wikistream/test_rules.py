from pathlib import Path

import yaml

from wikistream import rules

ROOT = Path(__file__).resolve().parents[3]
CONTRACT = yaml.safe_load((ROOT / "contracts/wiki.recentchange/v1/contract.yaml").read_text())
P = 1_797_211_960_000


def row(**changes):
    base = {
        "event_id": "e1",
        "wiki": "enwiki",
        "type": "edit",
        "namespace": 0,
        "title": "Main Page",
        "user": "editor-1",
        "bot": False,
        "minor": None,
        "timestamp": 1_797_211_900,
        "length_old": 10,
        "length_new": None,
    }
    return base | changes


def test_load_rules_reads_the_ten_validator_rules_in_id_order():
    got = [(r.id, r.field, r.check) for r in rules.load_rules(CONTRACT)]
    assert got == [
        ("R001", "event_id", "min_length"),
        ("R002", "wiki", "regex"),
        ("R003", "type", "in_set"),
        ("R004", "namespace", "between"),
        ("R005", "title", "length_between"),
        ("R006", "timestamp", "between"),
        ("R007", "timestamp", "not_after_produced"),
        ("R008", "timestamp", "not_before_produced"),
        ("R009", "length_old", "between"),
        ("R010", "length_new", "between"),
    ]


CASES = [
    ({}, None),
    ({"timestamp": 1_797_211_900_000}, "R006"),
    ({"event_id": ""}, "R001"),
    ({"wiki": "EN"}, "R002"),
    ({"wiki": "e"}, "R002"),
    ({"type": "Edit"}, "R003"),
    ({"namespace": -3}, "R004"),
    ({"namespace": 32767}, None),
    ({"title": ""}, "R005"),
    ({"title": "x" * 256}, "R005"),
    ({"title": "é" * 255}, None),
    ({"timestamp": 999_999_999}, "R006"),
    ({"timestamp": 1_797_211_960 + 300}, None),
    ({"timestamp": 1_797_211_960 + 301}, "R007"),
    ({"timestamp": 1_797_211_960 - 86_400}, None),
    ({"timestamp": 1_797_211_960 - 86_401}, "R008"),
    ({"length_old": None, "length_new": None}, None),
    ({"length_new": -1}, "R010"),
    ({"length_old": 2**31}, "R009"),
    ({"event_id": "", "wiki": "EN"}, "R001"),
]


def test_evaluate_gives_each_row_its_first_failing_rule_in_id_order():
    rows = [row(**changes) for changes, _ in CASES]
    got = rules.evaluate(rows, [P] * len(rows), rules.load_rules(CONTRACT))
    assert got == [want for _, want in CASES]


def test_the_first_failing_rule_is_the_lowest_id_whatever_the_contract_order():
    def not_null(rule_id, field):
        check = {"check": "not_null", "value": None}
        quality = [{"id": rule_id, "engine": "dcg-validator", "implementation": check}]
        return {"name": field, "quality": quality}

    contract = {"schema": [{"properties": [not_null("R002", "b"), not_null("R001", "a")]}]}
    assert rules.evaluate([{"a": None, "b": None}], [P], rules.load_rules(contract)) == ["R001"]


def test_evaluate_compares_each_row_with_its_own_produced_at():
    produced = [P, (1_797_211_900 - 301) * 1000]
    assert rules.evaluate([row(), row()], produced, rules.load_rules(CONTRACT)) == [None, "R007"]


def test_evaluate_handles_a_column_null_in_every_row():
    rows = [row(user=None, length_old=None, length_new=None)]
    assert rules.evaluate(rows, [P], rules.load_rules(CONTRACT)) == [None]


def test_evaluate_of_no_rows_is_empty():
    assert rules.evaluate([], [], rules.load_rules(CONTRACT)) == []


def test_v2_produced_rules_read_event_ts_in_milliseconds_and_v1_stays_in_seconds():
    v2 = rules.load_rules(
        yaml.safe_load((ROOT / "contracts/wiki.recentchange/v2/contract.yaml").read_text())
    )
    assert {r.id: r.unit for r in v2 if r.id in ("R007", "R008")} == {"R007": "ms", "R008": "ms"}
    assert {r.unit for r in rules.load_rules(CONTRACT) if r.id in ("R007", "R008")} == {"s"}
    stamps = [P - 1000, P + 300_000, P + 301_000, P - 86_400_000, P - 86_401_000]
    found = rules.evaluate([row(event_ts=t) for t in stamps], [P] * 5, v2)
    assert found == [None, None, "R007", None, "R008"]


def test_a_nanosecond_timestamp_is_dead_lettered_not_raised():
    huge = [row(timestamp=1_797_211_960_000_000_000), row(timestamp=-(1 << 62))]
    produced = [r for r in rules.load_rules(CONTRACT) if r.id in ("R007", "R008")]
    assert rules.evaluate(huge, [P, P], rules.load_rules(CONTRACT)) == ["R006", "R006"]
    assert rules.evaluate(huge, [P, P], produced) == ["R007", "R008"]

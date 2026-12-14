from datetime import date

import pytest

from wikistream.sunset import retire_refusals, sunset_notices

T = date(2027, 3, 14)
ONCALL = "wiki-ingest-oncall"


def consumer(name, contact, **extra):
    return {"id": name, "owner": "team", "contact": contact} | extra


def table():
    return [
        consumer("lander", ONCALL, migrated_to=2),
        consumer("spark-daily", "wiki-analytics-oncall"),
        consumer("translator-v2", ONCALL, internal=True),
    ]


@pytest.mark.parametrize(
    ("today", "seen", "expected"),
    [
        (date(2027, 3, 6), {"spark-daily"}, []),
        (date(2027, 3, 7), {"spark-daily"}, [("warn", "wiki-analytics-oncall")]),
        (date(2027, 3, 13), {"spark-daily"}, [("warn", "wiki-analytics-oncall")]),
        (date(2027, 3, 13), set(), []),
        (date(2027, 3, 13), {"translator-v2"}, []),
        (date(2027, 3, 14), {"spark-daily"}, [("page", ONCALL), ("page", "wiki-analytics-oncall")]),
        (date(2027, 3, 20), {"spark-daily"}, [("page", ONCALL), ("page", "wiki-analytics-oncall")]),
        (
            date(2027, 3, 20),
            {"lander", "spark-daily"},
            [("page", ONCALL)] * 2 + [("page", "wiki-analytics-oncall")],
        ),
        (date(2027, 3, 14), {"translator-v2"}, []),
        (date(2027, 1, 1), {"dash2"}, [("warn", ONCALL)]),
        (
            date(2027, 3, 14),
            {"dash2", "spark-daily"},
            [("warn", ONCALL)] + [("page", ONCALL), ("page", "wiki-analytics-oncall")],
        ),
    ],
)
def test_sunset_notices_by_distance_to_the_date(today, seen, expected):
    found = sunset_notices("wiki-recentchange", ONCALL, T, today, table(), seen)
    assert sorted((n.severity, n.owner) for n in found) == sorted(expected)
    assert len({n.dedup_key for n in found}) == len(found)
    assert all(str(today) in n.dedup_key for n in found)


@pytest.mark.parametrize(
    ("today", "consumers", "reasons"),
    [
        (date(2027, 3, 13), [consumer("a", "x", migrated_to=2)], ["before sunset 2027-03-14"]),
        (date(2027, 3, 14), [consumer("a", "x", migrated_to=2)], []),
        (date(2027, 3, 14), [consumer("a", "x")], ["a lacks migrated_to: 2"]),
        (date(2027, 3, 14), [consumer("a", "x", migrated_to=1)], ["a lacks migrated_to: 2"]),
        (
            date(2027, 3, 14),
            [consumer("a", "x", migrated_to=2), consumer("t", "x", internal=True)],
            [],
        ),
        (date(2027, 3, 14), [], []),
        (
            date(2027, 3, 1),
            [consumer("a", "x"), consumer("b", "x", migrated_to=2), consumer("c", "x")],
            ["before sunset 2027-03-14", "a lacks migrated_to: 2", "c lacks migrated_to: 2"],
        ),
    ],
)
def test_retire_refusals(today, consumers, reasons):
    assert retire_refusals(T, today, consumers) == reasons

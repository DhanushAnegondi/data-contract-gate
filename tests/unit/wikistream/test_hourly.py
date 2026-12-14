import pyarrow as pa
from tests.spark.dataset import F1, F2, H1, SALT

from wikistream import hourly, landing

SALT_B = SALT.encode()
EXPECTED_H1 = [
    {
        "wiki": "dewiki",
        "events": 2,
        "edits": 1,
        "new_pages": 0,
        "bot_events": 1,
        "distinct_editors": 1,
        "bytes_delta": 0,
    },
    {
        "wiki": "enwiki",
        "events": 3,
        "edits": 2,
        "new_pages": 1,
        "bot_events": 0,
        "distinct_editors": 2,
        "bytes_delta": 530,
    },
]


def table(items):
    rows = [
        landing.to_landing_row(r, 1, src, r["timestamp"] * 1000 + 2000, SALT_B) for r, src in items
    ]
    return pa.Table.from_pylist(rows, schema=landing.SCHEMA)


def sort(rows):
    return sorted(rows, key=lambda r: r["wiki"])


def test_hour_rows_dedup_on_event_id_keeping_the_lowest_src_offset():
    items = [F2[1], F2[2], *F1]
    assert sort(hourly.hourly_rows(table(items))) == EXPECTED_H1


def test_row_order_does_not_change_the_result():
    items = [F2[1], F2[2], *F1]
    assert sort(hourly.hourly_rows(table(items[::-1]))) == EXPECTED_H1


def test_an_hour_is_final_ten_minutes_after_its_end_by_the_watermark():
    end_ms = (H1 + 3600) * 1000
    assert hourly.is_final(H1 * 1000, end_ms + 600_000)
    assert not hourly.is_final(H1 * 1000, end_ms + 600_000 - 1)


def landed(event_id, src_offset, produced, wiki, type_, bot, editor, old, new):
    return {
        "src_offset": src_offset,
        "event_id": event_id,
        "wiki": wiki,
        "type": type_,
        "namespace": 0,
        "editor_key": None if editor is None else editor * 16,
        "bot": bot,
        "minor": None,
        "event_ts_ms": H1 * 1000,
        "length_old": old,
        "length_new": new,
        "produced_at_ms": produced,
    }


HAND_BUILT = [
    landed("e1", 30, 9, "enwiki", "new", True, b"C", 0, 1000),
    landed("e5", 20, 9, "dewiki", "categorize", True, None, 5, 5),
    landed("e1", 10, 9, "enwiki", "edit", False, b"A", 100, 150),
    landed("e2", 11, 9, "enwiki", "new", True, b"A", None, 200),
    landed("e3", 12, 9, "enwiki", "log", None, None, None, None),
    landed("e4", 13, 9, "enwiki", "edit", False, b"B", 300, 250),
    landed("e5", 20, 8, "dewiki", "edit", False, b"D", 0, 7),
    landed("e6", 40, 9, "frwiki", "new", None, None, None, None),
]


def test_each_measure_matches_a_hand_count_after_dedup_on_offset_then_produced_time():
    assert hourly.hourly_rows(pa.Table.from_pylist(HAND_BUILT, schema=landing.SCHEMA)) == [
        {
            "wiki": "dewiki",
            "events": 1,
            "edits": 1,
            "new_pages": 0,
            "bot_events": 0,
            "distinct_editors": 1,
            "bytes_delta": 7,
        },
        {
            "wiki": "enwiki",
            "events": 4,
            "edits": 2,
            "new_pages": 1,
            "bot_events": 1,
            "distinct_editors": 2,
            "bytes_delta": 200,
        },
        {
            "wiki": "frwiki",
            "events": 1,
            "edits": 0,
            "new_pages": 1,
            "bot_events": 0,
            "distinct_editors": 0,
            "bytes_delta": 0,
        },
    ]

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

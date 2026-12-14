import shutil
import uuid

import pytest
from tests.spark.dataset import (
    F1,
    F2,
    F3,
    F4,
    H2,
    ROOT,
    SALT,
    container_path,
    read_daily,
    rec,
    run_spark,
)

from wikistream import landing

pytestmark = pytest.mark.integration

SALT_B = SALT.encode()
GEN = [
    (rec(f"g{i}", "genwiki", "edit", f"u{i % 37}", H2 + i, lo=0, ln=i % 5), 1000 + i)
    for i in range(300)
]
GEN_DUPS = [
    (rec(f"g{i}", "genwiki", "edit", f"u{i % 37}", H2 + i, lo=0, ln=99), 5000 + i)
    for i in range(20)
]
ORPHAN = [(rec("orphan1", "enwiki", "edit", "zed", H2 + 1, lo=0, ln=777), 9000)]


def rows(items):
    return [
        landing.to_landing_row(r, 1, src, r["timestamp"] * 1000 + 2000, SALT_B) for r, src in items
    ]


@pytest.fixture(scope="module")
def daily():
    root = ROOT / "data/landing" / f"m14_spark_{uuid.uuid4().hex[:8]}"
    root.mkdir(parents=True)
    files = []
    for n, items in enumerate([F1, F2, F3, F4, GEN, GEN_DUPS]):
        files += landing.write_files(rows(items), root, "rc.clean", n * 1000, n * 1000 + 999)
    landing.write_files(rows(ORPHAN), root, "rc.clean", 9000, 9999)
    listing = root / "day.list"
    listing.write_text("\n".join(container_path(f.path) for f in files) + "\n")
    out = root / "_daily" / "day=2026-12-14" / "file-9"
    run_spark("2026-12-14", listing, out)
    yield {r["wiki"]: r for r in read_daily(out)}
    shutil.rmtree(root, ignore_errors=True)


def test_spark_daily_equals_the_hand_counts(daily):
    assert daily["enwiki"] == {
        "wiki": "enwiki",
        "events": 5,
        "edits": 4,
        "new_pages": 1,
        "bot_events": 0,
        "distinct_editors": 3,
        "bytes_delta": 570,
    }
    assert daily["dewiki"] == {
        "wiki": "dewiki",
        "events": 3,
        "edits": 2,
        "new_pages": 0,
        "bot_events": 1,
        "distinct_editors": 2,
        "bytes_delta": 5,
    }


def test_count_distinct_equals_a_python_set_and_duplicates_keep_the_lowest_offset(daily):
    editors = {r["editor_key"] for r in rows(GEN)}
    assert len(editors) == 37
    assert daily["genwiki"] == {
        "wiki": "genwiki",
        "events": 300,
        "edits": 300,
        "new_pages": 0,
        "bot_events": 0,
        "distinct_editors": len(editors),
        "bytes_delta": 600,
    }

import hashlib
import os

import pyarrow.parquet as pq
import pytest
from tests.spark.dataset import H1, H2, SALT, rec

from wikistream import landing

SALT_B = SALT.encode()


def key(user):
    return hashlib.sha256(SALT_B + user.encode()).digest()[:16]


def test_v1_record_maps_to_the_landing_row():
    r = rec("e1", "enwiki", "edit", "alice", H1 + 10, lo=100, ln=150)
    row = landing.to_landing_row(r, 1, 100, (H1 + 12) * 1000, SALT_B)
    assert row == {
        "src_offset": 100,
        "event_id": "e1",
        "wiki": "enwiki",
        "type": "edit",
        "namespace": 0,
        "editor_key": key("alice"),
        "bot": False,
        "minor": None,
        "event_ts_ms": (H1 + 10) * 1000,
        "length_old": 100,
        "length_new": 150,
        "produced_at_ms": (H1 + 12) * 1000,
    }


def test_null_user_has_no_editor_key():
    r = rec("e4", "dewiki", "edit", None, H1 + 40, bot=True)
    assert landing.to_landing_row(r, 1, 104, 5, SALT_B)["editor_key"] is None


def test_v2_record_maps_to_the_same_row_shape():
    r = {
        "event_id": "e1",
        "wiki": "enwiki",
        "type": "edit",
        "namespace": 0,
        "title": "t",
        "editor": "alice",
        "bot": False,
        "minor": True,
        "event_ts": (H1 + 10) * 1000 + 7,
        "length_old": None,
        "length_new": 3,
    }
    row = landing.to_landing_row(r, 2, 9, 11, SALT_B)
    assert (row["event_ts_ms"], row["editor_key"], row["minor"]) == (
        (H1 + 10) * 1000 + 7,
        key("alice"),
        True,
    )


def two_hour_rows():
    items = [
        (rec("e1", "enwiki", "edit", "alice", H1 + 10), 100, 3_000),
        (rec("e6", "enwiki", "edit", "alice", H2 + 5), 107, 9_000),
        (rec("e2", "enwiki", "edit", "bob", H1 + 20), 101, 4_000),
    ]
    return [landing.to_landing_row(r, 1, s, p, SALT_B) for r, s, p in items]


def test_one_file_per_event_hour_with_manifest_fields(tmp_path):
    files = landing.write_files(two_hour_rows(), tmp_path, "rc.clean", 0, 7)
    base = tmp_path / "wiki-recentchange/event_date=2026-12-14"
    name = "rc.clean-000000000000000-000000000000007.parquet"
    assert [(f.path, f.rows, f.max_event_ms, f.max_produced_at_ms) for f in files] == [
        (base / "hour=01" / name, 2, (H1 + 20) * 1000, 4_000),
        (base / "hour=02" / name, 1, (H2 + 5) * 1000, 9_000),
    ]
    assert [(f.first, f.last, f.event_hour.hour) for f in files] == [(0, 7, 1), (0, 7, 2)]
    table = pq.read_table(files[0].path)
    assert table.schema == landing.SCHEMA
    assert sorted(table.column("event_id").to_pylist()) == ["e1", "e2"]
    assert list(tmp_path.rglob("*.tmp")) == []


def test_a_failed_rename_leaves_no_final_file(tmp_path, monkeypatch):
    def boom(src, dst):
        raise OSError("disk gone")

    monkeypatch.setattr(os, "replace", boom)
    with pytest.raises(OSError):
        landing.write_files(two_hour_rows(), tmp_path, "rc.clean", 0, 7)
    assert list(tmp_path.rglob("*.parquet")) == []

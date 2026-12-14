from pathlib import Path

import pytest
from tests.fakes import FakeStream
from tests.spark.dataset import CACHE, F1, READER, publish

from wikistream import lander

SALT = b"lander-unit-salt"
H1 = 1_797_210_000_000
ALICE = bytes.fromhex("b8ebf5c19f433292f0249fcfc2213a57")
BOB = bytes.fromhex("d2f6166ecbe20c5b4ef377e76999c8a3")
CAROL = bytes.fromhex("0d7b539c01b9077398d88ad866d5e023")
COLUMNS = (
    "src_offset",
    "event_id",
    "wiki",
    "type",
    "namespace",
    "editor_key",
    "bot",
    "minor",
    "event_ts_ms",
    "length_old",
    "length_new",
    "produced_at_ms",
)


def ctx(tmp_path: Path):
    return lander.Context("rc.clean", CACHE, READER, tmp_path, SALT)


def test_a_salt_shorter_than_16_chars_is_refused():
    with pytest.raises(ValueError):
        lander.check_salt("fifteen-chars-x")
    assert lander.check_salt("sixteen-chars-xx") == b"sixteen-chars-xx"


def test_main_exits_2_on_a_short_salt(monkeypatch):
    monkeypatch.setenv("DCG_EDITOR_SALT", "short")
    assert lander.main([]) == 2


def test_rows_of_decodes_deliveries_and_takes_offsets_from_headers(tmp_path):
    stream = FakeStream()
    publish(stream, "rc.clean", F1)
    batch = list(stream.read_range("rc.clean", 0, stream.tail_offset("rc.clean")))
    want = [
        (100, "e1", "enwiki", "edit", 0, ALICE, False, None, H1 + 10_000, 100, 150, H1 + 12_000),
        (101, "e2", "enwiki", "edit", 0, BOB, False, None, H1 + 20_000, 200, 180, H1 + 22_000),
        (102, "e3", "enwiki", "new", 0, ALICE, False, None, H1 + 30_000, None, 500, H1 + 32_000),
        (104, "e4", "dewiki", "edit", 0, None, True, None, H1 + 40_000, 10, 10, H1 + 42_000),
        (105, "e5", "dewiki", "log", 0, CAROL, False, None, H1 + 50_000, None, None, H1 + 52_000),
    ]
    assert lander.rows_of(batch, ctx(tmp_path)) == [
        dict(zip(COLUMNS, w, strict=True)) for w in want
    ]

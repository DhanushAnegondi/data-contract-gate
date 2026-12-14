from pathlib import Path

import pytest
from tests.fakes import FakeStream
from tests.spark.dataset import CACHE, F1, READER, SALT, publish

from wikistream import lander, landing


def ctx(tmp_path: Path):
    return lander.Context("rc.clean", CACHE, READER, tmp_path, SALT.encode())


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
    batch = list(stream.read_range("rc.clean", 0, 5))
    rows = lander.rows_of(batch, ctx(tmp_path))
    want = [
        landing.to_landing_row(r, 1, src, r["timestamp"] * 1000 + 2000, SALT.encode())
        for r, src in F1
    ]
    assert rows == want

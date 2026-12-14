import threading

import pytest
from tests.integration.test_hourly import env, land, mart  # noqa: F401
from tests.spark.dataset import F1, H1

from wikistream import hourly

pytestmark = pytest.mark.integration


def test_a_second_runner_waits_until_the_first_has_committed(env, monkeypatch):  # noqa: F811
    land(env, F1)
    inside, release = threading.Event(), threading.Event()
    count = hourly.hourly_rows

    def held(table):
        if not inside.is_set():
            inside.set()
            release.wait(10)
        return count(table)

    monkeypatch.setattr(hourly, "hourly_rows", held)
    codes = []
    first = threading.Thread(target=lambda: codes.append(hourly.main(["--once"])))
    second = threading.Thread(target=lambda: codes.append(hourly.main(["--once"])))
    first.start()
    assert inside.wait(5)
    second.start()
    second.join(1)
    waited = second.is_alive()
    release.set()
    first.join(10)
    second.join(10)
    assert (waited, codes) == (True, [0, 0])
    assert [r[:8] for r in mart(env)] == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0),
        ("enwiki", H1, 3, 2, 1, 0, 2, 530),
    ]

import dataclasses

import pytest
from tests.fakes import offset_of
from tests.integration.test_hourly import env, land, mart  # noqa: F401
from tests.spark.dataset import F1, F3, F4, H1, publish

from wikistream import hourly, lander

pytestmark = pytest.mark.integration

F1_ROWS = [
    ("dewiki", H1, 2, 1, 0, 1, 1, 0),
    ("enwiki", H1, 3, 2, 1, 0, 2, 530),
]


def test_a_lander_restart_between_two_flushes_of_one_hour_gives_the_uninterrupted_rows(env):  # noqa: F811
    small = dataclasses.replace(env.ctx, flush_max=2)
    publish(env.stream, "rc.clean", F1)
    assert lander.run(small, env.stream, env.conn, stop_after=1) == 0
    assert hourly.main(["--once"]) == 0
    assert env.conn.execute("select count(*) from ops.landing_file").fetchone()[0] == 1
    assert lander.run(small, env.stream, env.conn, stop_after=offset_of(4)) == 0
    assert env.conn.execute("select count(*) from ops.landing_file").fetchone()[0] == 3
    assert hourly.main(["--once"]) == 0
    assert [r[:8] for r in mart(env)] == F1_ROWS
    assert {r[-1] for r in mart(env)} == {1}


def test_a_late_event_in_an_open_hour_updates_it_without_a_revision(env):  # noqa: F811
    land(env, F1)
    assert hourly.main(["--once"]) == 0
    land(env, F4)
    assert hourly.main(["--once"]) == 0
    assert mart(env) == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0, False, 1),
        ("enwiki", H1, 4, 3, 1, 0, 3, 540, False, 1),
    ]


def test_a_late_event_in_a_final_hour_bumps_the_revision_once_however_often_hourly_runs(env):  # noqa: F811
    land(env, F1)
    land(env, F3)
    assert hourly.main(["--once"]) == 0
    assert [r[-2:] for r in mart(env)][:2] == [(True, 1), (True, 1)]
    land(env, F4)
    for _ in range(3):
        assert hourly.main(["--once"]) == 0
    assert mart(env)[1] == ("enwiki", H1, 4, 3, 1, 0, 3, 540, True, 2)
    assert mart(env)[0][-1] == 1

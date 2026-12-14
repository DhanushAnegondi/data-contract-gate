import json
from collections import Counter

import pytest
from tests.integration.test_m13_flow import (  # noqa: F401
    env,
    fixture_lines,
    produce,
    read,
    reconcile,
    replay,
    scalar,
    validate,
    validator,
)

pytestmark = pytest.mark.integration

BAD = set(range(0, 200, 10))
EVERY = set(range(200))


def lines_with_every_tenth_in_ms():
    lines = fixture_lines(200)
    for i in BAD:
        event = json.loads(lines[i])
        lines[i] = json.dumps(event | {"timestamp": event["timestamp"] * 1000})
    return lines


def test_a_kill_between_publish_and_commit_leaves_every_offset_in_clean_or_dlq_exactly_once(
    env,
    monkeypatch,  # noqa: F811
):
    produce(env, lines_with_every_tenth_in_ms())
    real_commit = validator._commit

    def killed(*args, **kwargs):
        raise RuntimeError("killed between publish and commit")

    monkeypatch.setattr(validator, "_commit", killed)
    with pytest.raises(RuntimeError, match="killed"):
        validate(env, 199)
    monkeypatch.setattr(validator, "_commit", real_commit)
    assert validate(env, 199) == 0
    clean = {d.headers["event_id"]: d.headers["src_offset"] for d in read(env, env.clean)}
    assert set(clean.values()) == EVERY - BAD
    assert {d.headers["src_offset"] for d in read(env, env.dlq)} == BAD
    with_index = scalar(env, "select count(distinct dlq_key) from ops.dlq_index")
    assert with_index == len(BAD)
    assert scalar(env, "select sum(n_in) from ops.stream_commit") == 200
    assert reconcile.main(["--from", "0", "--to", "200"]) == 0


def test_replay_in_two_limited_runs_then_a_third_lands_each_dead_letter_once(env):  # noqa: F811
    produce(env, lines_with_every_tenth_in_ms())
    assert validate(env, 199) == 0
    assert len(read(env, env.clean)) == 180
    args = ["--contract", str(env.dir), "--rule", "R006", "--fix", "ts_ms_to_s"]
    assert replay.main([*args, "--limit", "8"]) == 0
    assert len(read(env, env.clean)) == 188
    assert replay.main(args) == 0
    assert len(read(env, env.clean)) == 200
    assert replay.main(args) == 0
    clean = read(env, env.clean)
    assert len(clean) == 200
    replayed = Counter(d.headers["src_offset"] for d in clean if d.headers["replay"] == 1)
    assert replayed == Counter(BAD)
    assert scalar(env, "select count(*) from ops.dlq_index where triage = 'replayed'") == 20
    assert reconcile.main(["--from", "0", "--to", "200"]) == 0

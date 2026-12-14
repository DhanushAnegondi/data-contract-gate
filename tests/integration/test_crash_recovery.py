import json
from collections import Counter

import psycopg
import pytest
from tests.integration.test_validator_flow import (  # noqa: F401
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


class CutsAfterDlqPublish:
    def __init__(self, inner):
        self.inner = inner
        self.publishes = 0

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def publish_batch(self, stream, messages):
        self.inner.publish_batch(stream, messages)
        self.publishes += 1
        if self.publishes == 1:
            raise RuntimeError("killed between the dlq publish and the clean publish")


def kill_before_commit(e, monkeypatch):
    def killed(*args, **kwargs):
        raise RuntimeError("killed before commit")

    monkeypatch.setattr(validator, "_commit", killed)
    with pytest.raises(RuntimeError, match="killed"):
        validate(e, 199)


def kill_after_commit(e, monkeypatch):
    real = validator._commit

    def killed(*args, **kwargs):
        real(*args, **kwargs)
        raise RuntimeError("killed after commit")

    monkeypatch.setattr(validator, "_commit", killed)
    with pytest.raises(RuntimeError, match="killed"):
        validate(e, 199)


def kill_between_the_two_publishes(e, monkeypatch):
    with psycopg.connect(e.dsn, autocommit=True) as conn:
        with pytest.raises(RuntimeError, match="killed"):
            validator.run(validator.context(e.dir), CutsAfterDlqPublish(e.stream), conn, 199)


@pytest.mark.parametrize(
    ("kill", "restart"),
    [
        (kill_before_commit, True),
        (kill_after_commit, False),
        (kill_between_the_two_publishes, True),
    ],
)
def test_after_a_kill_every_offset_is_in_clean_or_dlq_and_dedups_to_one(
    env,  # noqa: F811
    monkeypatch,
    kill,
    restart,  # noqa: F811
):
    produce(env, lines_with_every_tenth_in_ms())
    real_commit = validator._commit
    kill(env, monkeypatch)
    monkeypatch.setattr(validator, "_commit", real_commit)
    if restart:
        assert validate(env, 199) == 0
    clean = read(env, env.clean)
    dlq = read(env, env.dlq)
    clean_offsets = Counter(d.headers["src_offset"] for d in clean)
    dlq_offsets = Counter(d.headers["src_offset"] for d in dlq)
    assert set(clean_offsets) == EVERY - BAD
    assert set(dlq_offsets) == BAD
    assert all(clean_offsets[o] >= 1 for o in EVERY - BAD)
    assert all(dlq_offsets[o] >= 1 for o in BAD)
    assert len(clean) + len(dlq) >= 200
    assert len({d.headers["event_id"] for d in clean}) == 180
    assert len({d.headers["event_id"] for d in dlq}) == 20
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

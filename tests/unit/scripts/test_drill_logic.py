import contextlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from scripts import drill

SB = SimpleNamespace(
    schema={"type": "record", "name": "R", "fields": []},
    subject="s",
    work=Path("/nonexistent"),
    dir=drill.ROOT / "contracts/wiki.recentchange/v1",
)


class Boom(Exception): ...


def run(stop, body):
    calls = []
    try:
        drill.with_registry_down(
            lambda: calls.append("stop") or stop(), lambda: calls.append("start"), body
        )
    except Exception as e:
        calls.append(type(e).__name__)
    return calls


def raises(exc):
    def f():
        raise exc

    return f


def test_the_registry_restarts_after_a_body_that_passes():
    assert run(lambda: None, lambda: None) == ["stop", "start"]


def test_the_registry_restarts_after_a_body_that_fails():
    assert run(lambda: None, raises(Boom())) == ["stop", "start", "Boom"]


def test_the_registry_restarts_when_the_stop_itself_fails():
    assert run(raises(Boom()), lambda: None) == ["stop", "start", "Boom"]


def test_a_new_registration_against_a_dead_registry_fails_closed():
    closed, code = drill.new_registration_fails_closed("http://127.0.0.1:9", SB)
    assert (closed, code) == (True, 3)


def test_a_failed_expectation_raises_and_a_met_one_does_not(capsys):
    drill.expect("x", True, 1)
    with pytest.raises(drill.DrillFailed):
        drill.expect("y", False, 2)
    assert "y: 2 [WRONG]" in capsys.readouterr().out


def test_registry_outage_stops_the_registry_and_restarts_it_when_a_step_fails(monkeypatch):
    calls = []

    @contextlib.contextmanager
    def fake_sandbox():
        yield SimpleNamespace(tag="t")

    monkeypatch.setattr(drill, "sandbox", fake_sandbox)
    monkeypatch.setattr(drill, "publish", lambda sb, lines: None)
    monkeypatch.setattr(drill, "validate", lambda sb, stop_after: 0)
    monkeypatch.setattr(drill, "registry_reachable", lambda: True)
    monkeypatch.setattr(drill, "docker_stop_registry", lambda: calls.append("stop"))
    monkeypatch.setattr(drill, "docker_start_registry", lambda: calls.append("start"))
    with pytest.raises(drill.DrillFailed):
        drill.registry_outage(n=1)
    assert calls == ["stop", "start"]


def test_the_registry_url_is_restored_after_a_registration_check(monkeypatch):
    monkeypatch.setenv("REGISTRY_URL", "http://keep.me")
    drill.new_registration_fails_closed("http://127.0.0.1:9", SB)
    assert os.environ["REGISTRY_URL"] == "http://keep.me"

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


def test_a_new_registration_against_a_dead_registry_fails_closed():
    closed, code = drill.new_registration_fails_closed("http://127.0.0.1:9", SB)
    assert (closed, code) == (True, 3)


def test_a_failed_expectation_raises_and_a_met_one_does_not(capsys):
    drill.expect("x", True, 1)
    with pytest.raises(drill.DrillFailed):
        drill.expect("y", False, 2)
    assert "y: 2 [WRONG]" in capsys.readouterr().out


def test_the_registry_url_is_restored_after_a_registration_check(monkeypatch):
    monkeypatch.setenv("REGISTRY_URL", "http://keep.me")
    drill.new_registration_fails_closed("http://127.0.0.1:9", SB)
    assert os.environ["REGISTRY_URL"] == "http://keep.me"

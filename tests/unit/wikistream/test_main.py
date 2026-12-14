import sys
import types

import pytest

from wikistream import __main__ as cli

INTERFACES_COMMANDS = {
    "streams": "wikistream.streams:main",
    "produce": "wikistream.producer:main",
    "validate": "wikistream.validator:main",
    "replay": "wikistream.replay:main",
    "resume": "wikistream.halt:resume_main",
    "reconcile": "wikistream.reconcile:main",
    "land": "wikistream.lander:main",
    "hourly": "wikistream.hourly:main",
    "daily-inputs": "wikistream.daily_load:inputs_main",
    "load-daily": "wikistream.daily_load:load_main",
    "monitor": "wikistream.monitor:main",
    "translate": "wikistream.translate:main",
    "consumer-seen": "wikistream.sunset:seen_main",
    "sunset-check": "wikistream.sunset:check_main",
    "retire": "wikistream.sunset:retire_main",
}


def test_table_is_the_fifteen_commands_of_interfaces_md():
    assert cli.TABLE == INTERFACES_COMMANDS


def test_command_whose_module_is_missing_prints_not_built_and_exits_2(monkeypatch, capsys):
    monkeypatch.setitem(cli.TABLE, "produce", "wikistream_absent_module:main")
    assert cli.main(["produce"]) == 2
    assert "not built" in capsys.readouterr().err


def test_missing_dependency_inside_a_built_module_is_not_reported_as_not_built(
    monkeypatch, tmp_path
):
    (tmp_path / "half_built.py").write_text("import dependency_nobody_installed\n")
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setitem(cli.TABLE, "produce", "half_built:main")
    with pytest.raises(ModuleNotFoundError, match="dependency_nobody_installed"):
        cli.main(["produce"])


def test_dispatch_passes_remaining_args_to_main_argv_and_returns_its_exit_code(monkeypatch):
    seen = []
    mod = types.ModuleType("fake_cmd")
    mod.main = lambda argv: seen.append(argv) or 7
    monkeypatch.setitem(sys.modules, "fake_cmd", mod)
    monkeypatch.setitem(cli.TABLE, "validate", "fake_cmd:main")
    assert cli.main(["validate", "--contract", "contracts/x"]) == 7
    assert seen == [["--contract", "contracts/x"]]


def test_a_target_returning_none_is_a_bug_not_success(monkeypatch):
    mod = types.ModuleType("fake_cmd")
    mod.main = lambda argv: None
    monkeypatch.setitem(sys.modules, "fake_cmd", mod)
    monkeypatch.setitem(cli.TABLE, "validate", "fake_cmd:main")
    with pytest.raises(TypeError):
        cli.main(["validate"])


@pytest.mark.parametrize("argv", [[], ["no-such-command"]])
def test_no_command_or_unknown_command_exits_2_with_usage(argv, capsys):
    assert cli.main(argv) == 2
    assert "usage" in capsys.readouterr().err

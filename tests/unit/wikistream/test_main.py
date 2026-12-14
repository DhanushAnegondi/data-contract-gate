import sys
import types

import pytest

from wikistream import __main__ as cli


def test_dispatch_passes_remaining_args_to_main_argv_and_returns_its_exit_code(monkeypatch):
    seen = []
    mod = types.ModuleType("fake_cmd")
    mod.main = lambda argv: seen.append(argv) or 7
    monkeypatch.setitem(sys.modules, "fake_cmd", mod)
    monkeypatch.setitem(cli.TABLE, "validate", "fake_cmd:main")
    assert cli.main(["validate", "--contract", "contracts/x"]) == 7
    assert seen == [["--contract", "contracts/x"]]


@pytest.mark.parametrize("argv", [[], ["no-such-command"]])
def test_no_command_or_unknown_command_exits_2_with_usage(argv, capsys):
    assert cli.main(argv) == 2
    assert "usage" in capsys.readouterr().err

import json

import pytest
import yaml
from gate_helpers import ROOT, V1_DIR

from contractgate.lint import ODCS_SCHEMA, lint, main, schema_format

FIXTURES = ROOT / "tests/lint_fixtures"
CASES = sorted(p for p in FIXTURES.iterdir() if p.is_dir())
ODCS = json.loads(ODCS_SCHEMA.read_text())


def test_there_are_twenty_malformed_fixtures():
    assert len(CASES) == 20


@pytest.mark.parametrize("case", CASES, ids=lambda p: p.name)
def test_malformed_contract_is_rejected_with_its_reason(case):
    expected = case.name.split("-")[1]
    base_file = case / "base.yaml"
    base = yaml.safe_load(base_file.read_text()) if base_file.exists() else None
    contract_dir = next(p for p in case.iterdir() if p.is_dir())
    findings = lint(contract_dir, ODCS, base)
    assert expected in {f.check for f in findings}
    assert {f.failure_class for f in findings} == {"lint"}


def test_v1_contract_lints_clean_against_itself():
    base = yaml.safe_load((V1_DIR / "contract.yaml").read_text())
    assert lint(V1_DIR, ODCS, base) == []


def test_cli_exits_0_on_v1_and_2_on_a_fixture():
    assert main([str(V1_DIR)]) == 0
    assert main([str(CASES[0] / "v1")]) == 2


def test_format_is_chosen_by_schema_file_extension():
    def contract(name):
        return {"customProperties": [{"property": "schemaFile", "value": name}]}

    assert schema_format(contract("schema.avsc")) == "avro"
    assert schema_format(contract("schema.proto")) == "protobuf"

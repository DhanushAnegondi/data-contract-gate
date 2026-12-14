import json

import pytest
import yaml
from gate_helpers import ROOT, V1_DIR, proto_files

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


def test_proto3_optional_label_is_kept_and_compared(tmp_path):
    body = "  string a = 1;\n  optional int64 n = 2;\n"
    for declared, expected in (("optional int64", []), ("int64", ["L09"])):
        contract_dir = tmp_path / declared.replace(" ", "-") / "v1"
        contract_dir.mkdir(parents=True)
        for name, text in proto_files(body, [("a", "string"), ("n", declared)], ["a"]).items():
            (contract_dir / name).write_text(text)
        assert [f.check for f in lint(contract_dir, ODCS, None)] == expected


def test_proto_fields_come_from_the_first_message_only(tmp_path):
    contract_dir = tmp_path / "v1"
    contract_dir.mkdir()
    files = proto_files("  string a = 1;\n", [("a", "string")], ["a"])
    files["schema.proto"] += "message Editor {\n  string name = 1;\n}\n"
    for name, text in files.items():
        (contract_dir / name).write_text(text)
    assert lint(contract_dir, ODCS, None) == []

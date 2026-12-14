import json
import os

import yaml
from gate_helpers import mini_files

from contractgate.catalog import main

A = {"name": "a", "type": "int"}


def write_case(root, cid, label, expect, versions, head):
    case = root / cid
    for i, files in enumerate(versions, 1):
        (case / "versions" / str(i)).mkdir(parents=True)
        for n, t in files.items():
            (case / "versions" / str(i) / n).write_text(t)
    (case / "head").mkdir()
    for n, t in head.items():
        (case / "head" / n).write_text(t)
    meta = {"id": cid, "format": "avro", "label": label, "expect_check": expect, "why": "test"}
    (case / "case.yaml").write_text(yaml.safe_dump(meta))


def test_scores_a_breaking_and_a_safe_case(tmp_path):
    cases, out = tmp_path / "cases", tmp_path / "out"
    v1 = mini_files("m12-cat", [A])
    write_case(
        cases,
        "m12-break",
        "breaking",
        "REG",
        [v1],
        mini_files("m12-cat", [{"name": "a", "type": "string"}]),
    )
    optional = {"name": "b", "type": ["null", "string"], "default": None}
    write_case(cases, "m12-safe", "safe", None, [v1], mini_files("m12-cat", [A, optional]))
    assert main([str(cases), "--out", str(out)]) == 0
    score = json.loads((out / "score.json").read_text())
    assert [score[k] for k in ("tp", "tn", "fp", "fn", "errors")] == [1, 1, 0, 0, 0]
    rows = {r["id"]: r for r in score["cases"]}
    assert (rows["m12-break"]["predicted"], rows["m12-break"]["exit"]) == ("breaking", 1)
    assert "REG" in rows["m12-break"]["checks_fired"]
    assert {"lint", "REG", "RES"} <= set(rows["m12-break"]["checks_ran"])
    assert (rows["m12-safe"]["predicted"], rows["m12-safe"]["checks_fired"]) == ("safe", [])


def test_an_invalid_case_is_an_error(tmp_path):
    cases, out = tmp_path / "cases", tmp_path / "out"
    v1 = mini_files("m12-cat", [A])
    head = dict(v1, **{"contract.yaml": v1["contract.yaml"].replace("kind: DataContract", "")})
    write_case(cases, "m12-bad", "safe", None, [v1], head)
    assert main([str(cases), "--out", str(out)]) == 1
    score = json.loads((out / "score.json").read_text())
    assert (score["errors"], score["cases"][0]["predicted"], score["cases"][0]["exit"]) == (
        1,
        "error",
        2,
    )


def test_out_inside_the_case_tree_is_refused(tmp_path):
    cases = tmp_path / "cases"
    write_case(
        cases, "m12-x", "safe", None, [mini_files("m12-cat", [A])], mini_files("m12-cat", [A])
    )
    assert main([str(cases), "--out", str(cases / "out")]) == 1
    assert not (cases / "out").exists()


def test_a_case_that_crashes_check_is_an_error_not_an_abort(tmp_path, monkeypatch):
    def crash(argv):
        raise ValueError("boom")

    monkeypatch.setattr("contractgate.catalog.check_main", crash)
    cases, out = tmp_path / "cases", tmp_path / "out"
    optional = {"name": "b", "type": ["null", "string"], "default": None}
    head = mini_files("m12-cat", [A, optional])
    write_case(cases, "m12-crash", "safe", None, [mini_files("m12-cat", [A])], head)
    assert main([str(cases), "--out", str(out)]) == 1
    row = json.loads((out / "score.json").read_text())["cases"][0]
    assert (row["predicted"], row["exit"]) == ("error", None)


def test_same_size_edit_with_preserved_mtime_is_committed(tmp_path):
    cases, out = tmp_path / "cases", tmp_path / "out"
    v1 = mini_files("m12-cat", [A])
    head = dict(
        v1, **{"contract.yaml": v1["contract.yaml"].replace("status: active", "status: ACTIVE")}
    )
    write_case(cases, "m12-mtime", "safe", None, [v1], head)
    for path in (cases / "m12-mtime").rglob("*.yaml"):
        os.utime(path, (1_700_000_000, 1_700_000_000))
    assert main([str(cases), "--out", str(out)]) == 0
    row = json.loads((out / "score.json").read_text())["cases"][0]
    assert (row["predicted"], row["exit"]) == ("safe", 0)


def test_missing_or_empty_cases_dir_exits_2(tmp_path):
    (tmp_path / "empty").mkdir()
    for cases in (tmp_path / "missing", tmp_path / "empty"):
        assert main([str(cases), "--out", str(tmp_path / "out")]) == 2

import json
import shutil
import subprocess
import uuid

import pytest
import yaml
from gate_helpers import commit_dir, git, mini_files, proto_files, v1_files

from contractgate.check import main
from contractgate.report import MARKER, STEPS

REL = "contracts/wiki.recentchange/v1"


def run(repo, base, head, tmp_path):
    out = tmp_path / f"out-{uuid.uuid4().hex[:6]}"
    argv = ["--repo", str(repo), "--base", base, "--head", head, "--out", str(out)]
    code = main([*argv, "--subject-prefix", f"m12-{uuid.uuid4().hex[:8]}-"])
    return code, out


def read(out):
    return json.loads((out / "gate-report.json").read_text())


def pr(repo, rel, files):
    git(repo, "checkout", "-q", "-b", f"pr-{uuid.uuid4().hex[:6]}")
    return commit_dir(repo, rel, files, "pr")


def edited_v1(edit_contract=None, edit_schema=None, edit_consumers=None):
    files = v1_files()
    for name, edit in (
        ("contract.yaml", edit_contract),
        ("consumers.yaml", edit_consumers),
    ):
        if edit:
            doc = yaml.safe_load(files[name])
            edit(doc)
            files[name] = yaml.safe_dump(doc, sort_keys=False)
    if edit_schema:
        doc = json.loads(files["schema.avsc"])
        edit_schema(doc)
        files["schema.avsc"] = json.dumps(doc)
    return files


def test_description_edit_passes_and_writes_both_files(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())
    head = pr(repo, REL, edited_v1(lambda c: c["description"].update(purpose="reworded")))
    code, out = run(repo, base, head, tmp_path)
    assert code == 0
    report = read(out)
    assert (report["outcome"], report["exit"], report["findings"]) == ("pass", 0, [])
    assert (report["base_sha"], report["head_sha"]) == (base, head)
    assert [s["step"] for s in report["steps"]] == list(STEPS)
    ran = {s["step"] for s in report["steps"] if s["ran"]}
    assert {"REG", "RES", "semantic"} <= ran and "BUF" not in ran
    assert (out / "gate-comment.md").read_text().startswith(MARKER)


def test_removed_field_is_breaking_and_names_its_readers(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())

    def drop_contract(c):
        props = c["schema"][0]["properties"]
        props[:] = [p for p in props if p["name"] != "title"]

    def drop_consumer_field(d):
        for c in d["consumers"]:
            c["fields"] = [f for f in c["fields"] if f != "title"]

    def drop_schema(s):
        s["fields"] = [f for f in s["fields"] if f["name"] != "title"]

    head = pr(repo, REL, edited_v1(drop_contract, drop_schema, drop_consumer_field))
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    report = read(out)
    assert report["outcome"] == "breaking"
    assert {f["check"] for f in report["findings"]} == {"REG", "RES", "S01", "S06"}
    translator = next(r for r in report["affected"] if r["id"] == "translator-v2")
    assert translator["fields_hit"] == ["title"]
    assert "expand and contract" in (out / "gate-comment.md").read_text()


def test_malformed_head_is_lint_exit_2(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())
    head = pr(repo, REL, edited_v1(lambda c: c.pop("kind")))
    code, out = run(repo, base, head, tmp_path)
    assert code == 2
    report = read(out)
    assert report["outcome"] == "lint"
    assert "L02" in {f["check"] for f in report["findings"]}


def test_changed_registry_subject_is_lint_exit_2(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())

    def edit(c):
        next(p for p in c["customProperties"] if p["property"] == "registrySubject")["value"] = "x"

    code, out = run(repo, base, pr(repo, REL, edited_v1(edit)), tmp_path)
    assert code == 2
    assert {f["check"] for f in read(out)["findings"]} == {"L11"}


def drop_dashboard(d):
    d["consumers"] = [c for c in d["consumers"] if c["id"] != "wiki-trends-dashboard"]


def test_dropping_a_consumer_alone_passes(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())
    head = pr(repo, REL, edited_v1(edit_consumers=drop_dashboard))
    assert run(repo, base, head, tmp_path)[0] == 0


def test_dropping_a_consumer_with_another_change_is_lint(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())
    files = edited_v1(lambda c: c["description"].update(purpose="x"), edit_consumers=drop_dashboard)
    code, out = run(repo, base, pr(repo, REL, files), tmp_path)
    assert code == 2
    assert {f["check"] for f in read(out)["findings"]} == {"L12"}


def test_shallow_clone_exits_3(repo, tmp_path):
    base = commit_dir(repo, REL, v1_files())
    head = commit_dir(repo, REL, edited_v1(lambda c: c["description"].update(purpose="x")))
    shallow = tmp_path / "shallow"
    subprocess.run(
        ["git", "clone", "-q", "--depth", "2", f"file://{repo}", str(shallow)], check=True
    )
    code, out = run(shallow, base, head, tmp_path)
    assert code == 3
    assert read(out)["outcome"] == "infra"


def test_new_contract_dir_is_a_bootstrap(repo, tmp_path):
    (repo / "README").write_text("x")
    git(repo, "add", "README")
    git(repo, "commit", "-qm", "init")
    base = git(repo, "rev-parse", "HEAD")
    code, out = run(repo, base, pr(repo, REL, v1_files()), tmp_path)
    assert code == 0
    assert not {s["step"] for s in read(out)["steps"] if s["ran"]} & {"REG", "RES"}


def test_three_version_trap_through_check(repo, tmp_path):
    a = {"name": "a", "type": "int"}
    commit_dir(repo, "contracts/m/v1", mini_files("m12-x", [a]))
    base = commit_dir(
        repo,
        "contracts/m/v1",
        mini_files("m12-x", [a, {"name": "b", "type": "string", "default": "x"}]),
    )
    head = pr(repo, "contracts/m/v1", mini_files("m12-x", [a, {"name": "b", "type": "string"}]))
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    assert {f["check"] for f in read(out)["findings"]} == {"REG", "RES", "S04"}


PROTO_AB = "  string a = 1;\n  int32 b = 2;\n"
PROPS_AB = [("a", "string"), ("b", "int32")]


def test_proto_delete_without_reserved_is_breaking(repo, tmp_path):
    base = commit_dir(repo, "contracts/p/v1", proto_files(PROTO_AB, PROPS_AB, ["a"]))
    head = pr(repo, "contracts/p/v1", proto_files("  string a = 1;\n", [("a", "string")], ["a"]))
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    report = read(out)
    assert {(f["check"], f["field"]) for f in report["findings"]} == {("BUF", "b")}
    assert {s["step"] for s in report["steps"] if s["ran"]} >= {"BUF"}


def test_proto_delete_with_reserved_passes(repo, tmp_path):
    base = commit_dir(repo, "contracts/p/v1", proto_files(PROTO_AB, PROPS_AB, ["a"]))
    body = '  reserved 2;\n  reserved "b";\n  string a = 1;\n'
    head = pr(repo, "contracts/p/v1", proto_files(body, [("a", "string")], ["a"]))
    assert run(repo, base, head, tmp_path)[0] == 0


def test_deleting_a_contract_dir_is_lint(repo, tmp_path):
    commit_dir(repo, "contracts/other/v1", mini_files("m12-keep", [{"name": "a", "type": "int"}]))
    base = commit_dir(repo, REL, v1_files())
    git(repo, "checkout", "-q", "-b", "pr-delete")
    git(repo, "rm", "-rq", REL)
    git(repo, "commit", "-qm", "delete")
    code, out = run(repo, base, git(repo, "rev-parse", "HEAD"), tmp_path)
    assert code == 2
    assert {f["check"] for f in read(out)["findings"]} == {"L15"}


A_INT = {"name": "a", "type": "int"}
A_STRING = {"name": "a", "type": "string"}


def checks(out):
    return {f["check"] for f in read(out)["findings"]}


def test_type_change_in_a_dir_with_a_space_is_breaking(repo, tmp_path):
    rel = "contracts/my contract/v1"
    base = commit_dir(repo, rel, mini_files("m12-space", [A_INT]))
    code, out = run(repo, base, pr(repo, rel, mini_files("m12-space", [A_STRING])), tmp_path)
    assert code == 1
    assert "REG" in checks(out)


def test_two_dirs_declaring_one_subject_is_lint(repo, tmp_path):
    base = commit_dir(repo, "contracts/m/v1", mini_files("m12-dup", [A_INT]))
    code, out = run(
        repo, base, pr(repo, "contracts/n/v1", mini_files("m12-dup", [A_STRING])), tmp_path
    )
    assert code == 2
    assert checks(out) == {"L14"}


def test_new_dir_reusing_a_retired_subject_gets_its_history(repo, tmp_path):
    commit_dir(repo, "contracts/m/v1", mini_files("m12-reuse", [A_INT]))
    git(repo, "rm", "-rq", "contracts/m")
    git(repo, "commit", "-qm", "retire")
    base = git(repo, "rev-parse", "HEAD")
    code, out = run(
        repo, base, pr(repo, "contracts/n/v1", mini_files("m12-reuse", [A_STRING])), tmp_path
    )
    assert code == 1
    assert "REG" in checks(out)


def renamed(files, schema_file):
    contract = yaml.safe_load(files["contract.yaml"])
    contract["customProperties"][2]["value"] = schema_file
    schema = files["schema.avsc"]
    return {
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "consumers.yaml": files["consumers.yaml"],
        schema_file: schema,
    }


def test_history_follows_a_renamed_schema_file(repo, tmp_path):
    rel = "contracts/m/v1"
    commit_dir(repo, rel, mini_files("m12-ren", [A_INT]))
    commit_dir(
        repo, rel, mini_files("m12-ren", [A_INT, {"name": "f", "type": "int", "default": 0}])
    )
    base = commit_dir(repo, rel, renamed(mini_files("m12-ren", [A_INT]), "renamed.avsc"))
    f_string = {"name": "f", "type": "string", "default": ""}
    head = pr(repo, rel, renamed(mini_files("m12-ren", [A_INT, f_string]), "renamed.avsc"))
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    assert "REG" in checks(out)


def with_extra(body):
    files = proto_files(PROTO_AB, PROPS_AB, ["a"])
    return {
        **files,
        "extra.proto": f'syntax = "proto3";\npackage m12;\nmessage Extra {{\n{body}}}\n',
    }


def test_deleting_a_sibling_proto_field_is_breaking(repo, tmp_path):
    commit_dir(repo, "contracts/p/v1", with_extra(""))
    base = commit_dir(repo, "contracts/p/v1", with_extra("  int32 y = 2;\n"))
    code, out = run(repo, base, pr(repo, "contracts/p/v1", with_extra("")), tmp_path)
    assert code == 1
    assert checks(out) == {"BUF"}


def test_buf_checks_every_prior_revision_of_the_dir(repo, tmp_path):
    commit_dir(repo, "contracts/p/v1", with_extra("  int32 y = 2;\n"))
    commit_dir(repo, "contracts/p/v1", with_extra(""))
    base = commit_dir(repo, "contracts/p/v1", with_extra("  int32 x = 3;\n"))
    head = pr(repo, "contracts/p/v1", with_extra("  int32 x = 3;\n  string y = 2;\n"))
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    assert checks(out) == {"BUF"}


def readers_file(files):
    contract = yaml.safe_load(files["contract.yaml"])
    contract["customProperties"].append({"property": "consumersFile", "value": "readers.yaml"})
    return {
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "schema.avsc": files["schema.avsc"],
        "readers.yaml": files["consumers.yaml"],
    }


def test_removed_field_read_through_a_named_consumers_file_is_s06(repo, tmp_path):
    f = {"name": "f", "type": "int", "default": 0}
    base = commit_dir(
        repo, "contracts/m/v1", readers_file(mini_files("m12-cf", [A_INT, f], readers=["a", "f"]))
    )
    head = pr(repo, "contracts/m/v1", readers_file(mini_files("m12-cf", [A_INT], readers=["a"])))
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    assert checks(out) == {"S06"}
    assert [r["id"] for r in read(out)["affected"]] == ["reader"]


def test_duplicate_proto_field_number_is_lint(repo, tmp_path):
    (repo / "README").write_text("x")
    git(repo, "add", "README")
    git(repo, "commit", "-qm", "init")
    base = git(repo, "rev-parse", "HEAD")
    files = proto_files("  string a = 1;\n  int32 b = 1;\n", PROPS_AB, ["a"])
    code, out = run(repo, base, pr(repo, "contracts/p/v1", files), tmp_path)
    assert code == 2
    assert checks(out) == {"L05"}


def test_missing_npx_is_infra_exit_3_with_a_report(repo, tmp_path, monkeypatch):
    base = commit_dir(repo, "contracts/p/v1", proto_files(PROTO_AB, PROPS_AB, ["a"]))
    head = pr(repo, "contracts/p/v1", proto_files(f"  // note\n{PROTO_AB}", PROPS_AB, ["a"]))
    git_only = tmp_path / "bin"
    git_only.mkdir()
    (git_only / "git").symlink_to(shutil.which("git"))
    monkeypatch.setenv("PATH", str(git_only))
    code, out = run(repo, base, head, tmp_path)
    assert code == 3
    report = read(out)
    assert (report["outcome"], checks(out)) == ("infra", {"INFRA"})
    assert "npx" in report["findings"][0]["message"]


def moved(repo, old_rel, new_rel, files):
    git(repo, "checkout", "-q", "-b", f"pr-{uuid.uuid4().hex[:6]}")
    git(repo, "rm", "-rq", old_rel)
    return commit_dir(repo, new_rel, files, "move")


@pytest.mark.parametrize("renames", ["true", "false"])
def test_moving_a_dir_to_a_new_subject_is_lint(repo, tmp_path, renames):
    git(repo, "config", "diff.renames", renames)
    base = commit_dir(repo, "contracts/m/v1", mini_files("m12-mvA", [A_INT]))
    head = moved(repo, "contracts/m", "contracts/m-new/v1", mini_files("m12-mvB", [A_STRING]))
    code, out = run(repo, base, head, tmp_path)
    assert code == 2
    assert checks(out) == {"L15"}


@pytest.mark.parametrize("renames", ["true", "false"])
def test_clean_move_of_an_unchanged_contract_passes(repo, tmp_path, renames):
    git(repo, "config", "diff.renames", renames)
    base = commit_dir(repo, "contracts/m/v1", mini_files("m12-mv", [A_INT]))
    head = moved(repo, "contracts/m", "contracts/m-new/v1", mini_files("m12-mv", [A_INT]))
    code, out = run(repo, base, head, tmp_path)
    assert (code, read(out)["findings"]) == (0, [])


def sunset(files, when, migrated):
    contract = yaml.safe_load(files["contract.yaml"])
    contract["customProperties"].append({"property": "sunsetDate", "value": when})
    consumers = yaml.safe_load(files["consumers.yaml"])
    if migrated:
        consumers["consumers"][0]["migrated_to"] = 2
    return {
        **files,
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "consumers.yaml": yaml.safe_dump(consumers, sort_keys=False),
    }


@pytest.mark.parametrize(
    ("when", "migrated", "expected"),
    [("2020-01-01", True, 0), ("2999-01-01", True, 2), ("2020-01-01", False, 2)],
    ids=["sunset-passed-all-migrated", "sunset-ahead", "reader-not-migrated"],
)
def test_removing_a_subject_needs_its_sunset_and_migrated_readers(
    repo, tmp_path, when, migrated, expected
):
    commit_dir(repo, "contracts/keep/v1", mini_files("m12-keep", [A_INT]))
    base = commit_dir(
        repo, "contracts/m/v1", sunset(mini_files("m12-sun", [A_INT]), when, migrated)
    )
    git(repo, "checkout", "-q", "-b", "pr-retire")
    git(repo, "rm", "-rq", "contracts/m")
    git(repo, "commit", "-qm", "retire")
    code, out = run(repo, base, git(repo, "rev-parse", "HEAD"), tmp_path)
    assert code == expected
    assert checks(out) == ({"L15"} if expected else set())


def test_moved_dir_keeps_its_base_readers_for_s06(repo, tmp_path):
    f = {"name": "f", "type": "int", "default": 0}
    base = commit_dir(repo, "contracts/m/v1", mini_files("m12-mvc", [A_INT, f], readers=["a", "f"]))
    head = moved(
        repo, "contracts/m", "contracts/m-new/v1", mini_files("m12-mvc", [A_INT], readers=["a"])
    )
    code, out = run(repo, base, head, tmp_path)
    assert code == 1
    assert checks(out) == {"S06"}
    assert [r["id"] for r in read(out)["affected"]] == ["reader"]


@pytest.mark.parametrize(
    "broken", ["customProperties: [\n", "- not a mapping\n", "customProperties: [oops]\n"]
)
def test_unparsable_old_contract_is_skipped_with_an_info_note(repo, tmp_path, broken):
    commit_dir(repo, "contracts/m/v1", mini_files("m12-ok", [A_INT]))
    bad = commit_dir(repo, "contracts/x/v1", {"contract.yaml": broken})
    base = commit_dir(repo, "contracts/x/v1", mini_files("m12-fixed", [A_INT]))
    files = mini_files("m12-ok", [A_INT])
    head = pr(repo, "contracts/m/v1", {**files, "schema.avsc": files["schema.avsc"] + "\n"})
    code, out = run(repo, base, head, tmp_path)
    assert code == 0
    notes = [(f["check"], f["class"]) for f in read(out)["findings"]]
    assert notes == [("INFO", "info")]
    message = read(out)["findings"][0]["message"]
    assert bad in message and "contracts/x/v1/contract.yaml" in message


def test_declared_subject_without_a_readable_base_schema_is_a_bootstrap(repo, tmp_path):
    files = mini_files("m12-noschema", [A_INT])
    base = commit_dir(
        repo, "contracts/m/v1", {k: v for k, v in files.items() if k != "schema.avsc"}
    )
    code, out = run(repo, base, pr(repo, "contracts/m/v1", files), tmp_path)
    assert (code, read(out)["findings"]) == (0, [])
    ran = {s["step"] for s in read(out)["steps"] if s["ran"]}
    assert not {"REG", "RES"} & ran


def reshaped(files, contract_id=None, extra_reader=False, purpose=None):
    contract = yaml.safe_load(files["contract.yaml"])
    consumers = yaml.safe_load(files["consumers.yaml"])
    if contract_id:
        contract["id"] = consumers["contract"] = contract_id
    if purpose:
        contract["description"] = {"purpose": purpose}
    if extra_reader:
        consumers["consumers"].append(
            {"id": "other", "owner": "team-b", "contact": "team-b-oncall", "fields": ["a"]}
        )
    return {
        **files,
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "consumers.yaml": yaml.safe_dump(consumers, sort_keys=False),
    }


def test_moved_dir_keeps_its_identity_check(repo, tmp_path):
    base = commit_dir(repo, "contracts/m/v1", mini_files("m12-mvid", [A_INT]))
    files = reshaped(mini_files("m12-mvid", [A_INT]), contract_id="m12-other")
    code, out = run(repo, base, moved(repo, "contracts/m", "contracts/m-new/v1", files), tmp_path)
    assert (code, checks(out)) == (2, {"L11"})


def test_moved_dir_keeps_its_consumer_drop_check(repo, tmp_path):
    base = commit_dir(
        repo, "contracts/m/v1", reshaped(mini_files("m12-mvdrop", [A_INT]), extra_reader=True)
    )
    files = reshaped(mini_files("m12-mvdrop", [A_INT]), purpose="reworded")
    code, out = run(repo, base, moved(repo, "contracts/m", "contracts/m-new/v1", files), tmp_path)
    assert (code, checks(out)) == (2, {"L12"})


@pytest.mark.parametrize(
    ("name", "text"),
    [("consumers.yaml", "- not a mapping\n"), ("contract.yaml", "customProperties: [\n")],
    ids=["consumers-not-a-mapping", "contract-does-not-parse"],
)
def test_removing_an_invalid_base_contract_is_an_info_note(repo, tmp_path, name, text):
    commit_dir(repo, "contracts/keep/v1", mini_files("m12-keep", [A_INT]))
    base = commit_dir(repo, "contracts/x/v1", {**mini_files("m12-bad", [A_INT]), name: text})
    git(repo, "checkout", "-q", "-b", "pr-remove-bad")
    git(repo, "rm", "-rq", "contracts/x")
    git(repo, "commit", "-qm", "remove")
    code, out = run(repo, base, git(repo, "rev-parse", "HEAD"), tmp_path)
    assert (code, checks(out)) == (0, {"INFO"})
    assert "contracts/x/v1" in read(out)["findings"][0]["message"]

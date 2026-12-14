import json

import httpx
from gate_helpers import REGISTRY_URL, commit_dir, git, mini_files, record, subject

from contractgate.register import main

REL = "contracts/m/v1"
A = {"name": "a", "type": "int"}
B = {"name": "b", "type": ["null", "string"], "default": None}


def live_versions(name: str) -> list[int]:
    r = httpx.get(f"{REGISTRY_URL}/subjects/{name}/versions")
    return [] if r.status_code == 404 else r.json()


def register(repo) -> int:
    return main(["--repo", str(repo), "--contract", REL])


def test_backfills_in_order_then_is_idempotent(repo, cleanup_subjects):
    name = subject("reg")
    cleanup_subjects.append(name)
    commit_dir(repo, REL, mini_files(name, [A]))
    commit_dir(repo, REL, mini_files(name, [A, B]))
    assert register(repo) == 0
    assert live_versions(name) == [1, 2]
    v2 = httpx.get(f"{REGISTRY_URL}/subjects/{name}/versions/2").json()["schema"]
    assert [f["name"] for f in json.loads(v2)["fields"]] == ["a", "b"]
    mode = httpx.get(f"{REGISTRY_URL}/config/{name}").json()["compatibilityLevel"]
    assert mode == "FULL_TRANSITIVE"
    assert register(repo) == 0
    assert live_versions(name) == [1, 2]


def seed_live(name: str, schema: dict, mode: str) -> None:
    httpx.put(f"{REGISTRY_URL}/config/{name}", json={"compatibility": mode}).raise_for_status()
    httpx.post(
        f"{REGISTRY_URL}/subjects/{name}/versions", json={"schema": json.dumps(schema)}
    ).raise_for_status()


def test_live_history_not_a_prefix_is_drift(repo, cleanup_subjects):
    name = subject("drift")
    cleanup_subjects.append(name)
    seed_live(name, record({"name": "z", "type": "string"}), "FULL_TRANSITIVE")
    commit_dir(repo, REL, mini_files(name, [A]))
    assert register(repo) == 3
    assert live_versions(name) == [1]


def test_live_mode_mismatch_is_drift(repo, cleanup_subjects):
    name = subject("mode")
    cleanup_subjects.append(name)
    seed_live(name, record(A), "BACKWARD")
    commit_dir(repo, REL, mini_files(name, [A]))
    commit_dir(repo, REL, mini_files(name, [A, B]))
    assert register(repo) == 3
    assert live_versions(name) == [1]


def test_incompatible_backfill_exits_1(repo, cleanup_subjects):
    name = subject("409")
    cleanup_subjects.append(name)
    commit_dir(repo, REL, mini_files(name, [A]))
    commit_dir(repo, REL, mini_files(name, [{"name": "a", "type": "string"}]))
    assert register(repo) == 1
    assert live_versions(name) == [1]


def test_refuses_off_main_or_with_a_dirty_tree(repo):
    commit_dir(repo, REL, mini_files(subject("off"), [A]))
    git(repo, "checkout", "-q", "-b", "feature")
    assert register(repo) == 3
    git(repo, "checkout", "-q", "main")
    (repo / "dirty").write_text("x")
    assert register(repo) == 3


C = {"name": "c", "type": ["null", "string"], "default": None}


def test_returning_to_an_earlier_schema_adds_no_version_and_retry_agrees(
    repo, cleanup_subjects, capsys
):
    name = subject("aba")
    cleanup_subjects.append(name)
    for fields in ([A], [A, B], [A], [A, C]):
        commit_dir(repo, REL, mini_files(name, fields))
    first = register(repo), capsys.readouterr().out
    retry = register(repo), capsys.readouterr().out
    assert first == retry
    assert first[0] == 0
    live = [
        [
            f["name"]
            for f in json.loads(
                httpx.get(f"{REGISTRY_URL}/subjects/{name}/versions/{v}").json()["schema"]
            )["fields"]
        ]
        for v in live_versions(name)
    ]
    assert live == [["a"], ["a", "b"], ["a", "c"]]

import json
import subprocess
from pathlib import Path

import pytest
import yaml
from gate_helpers import commit_dir, git, mini_files

from contractgate.git import git as git_strict
from contractgate.history import prior_versions
from contractgate.report import GateInfraError

REL = "contracts/m/v1"
A = [{"name": "a", "type": "int"}]
AB = [*A, {"name": "b", "type": ["null", "string"], "default": None}]


def test_versions_follow_first_parent_and_collapse_equal_snapshots(repo):
    commit_dir(repo, REL, mini_files("s", A))
    files = mini_files("s", A)
    contract = yaml.safe_load(files["contract.yaml"])
    contract["description"] = {"purpose": "edited"}
    s2 = commit_dir(repo, REL, {**files, "contract.yaml": yaml.safe_dump(contract)})
    s3 = commit_dir(repo, REL, mini_files("s", AB))
    versions = prior_versions(repo, "main", Path(REL))
    assert [(v.version, v.sha) for v in versions] == [(1, s2), (2, s3)]
    assert versions[0].contract["description"] == {"purpose": "edited"}
    assert [f["name"] for f in json.loads(versions[1].schema_text)["fields"]] == ["a", "b"]


def test_side_branch_commits_are_not_versions(repo):
    s1 = commit_dir(repo, REL, mini_files("s", A))
    git(repo, "checkout", "-q", "-b", "feature")
    commit_dir(repo, REL, mini_files("s", AB))
    commit_dir(repo, REL, mini_files("s", [*AB, {"name": "c", "type": "int", "default": 0}]))
    git(repo, "checkout", "-q", "main")
    git(repo, "merge", "-q", "--no-ff", "-m", "merge", "feature")
    merge = git(repo, "rev-parse", "HEAD")
    assert [v.sha for v in prior_versions(repo, "main", Path(REL))] == [s1, merge]


def test_dir_absent_at_ref_is_a_bootstrap(repo):
    commit_dir(repo, "contracts/other/v1", mini_files("s", A))
    assert prior_versions(repo, "main", Path(REL)) == []


def test_shallow_clone_is_an_infra_error(repo, tmp_path):
    commit_dir(repo, REL, mini_files("s", A))
    commit_dir(repo, REL, mini_files("s", AB))
    shallow = tmp_path / "shallow"
    subprocess.run(
        ["git", "clone", "-q", "--depth", "1", f"file://{repo}", str(shallow)], check=True
    )
    with pytest.raises(GateInfraError, match="shallow"):
        prior_versions(shallow, "HEAD", Path(REL))


def test_git_error_carries_the_message_git_printed(repo):
    commit_dir(repo, REL, mini_files("s", A))
    with pytest.raises(GateInfraError, match="nothing to commit"):
        git_strict(repo, "-c", "user.name=t", "-c", "user.email=t@localhost", "commit", "-m", "x")

import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

from contractgate.git import blob, git, require_full_clone
from contractgate.lint import custom
from contractgate.report import PriorVersion

CONTRACT_FILE = re.compile(r"contracts/[^/]+/v[^/]+/contract\.yaml")


@dataclass(frozen=True)
class DirRevision:
    version: int
    sha: str
    contract_dir: Path


@dataclass(frozen=True)
class History:
    versions: list[PriorVersion]
    dir_revisions: list[DirRevision]


def subject_history(repo: Path, ref: str, subject: str) -> History:
    """First-parent history of `ref` for every contract dir that declared `subject`."""
    require_full_clone(repo)
    versions: list[PriorVersion] = []
    revisions: list[DirRevision] = []
    trees: list[str] = []
    for sha, contract_dir, contract in _snapshots(repo, ref, subject):
        schema_text = blob(repo, sha, contract_dir / custom(contract)["schemaFile"])
        if schema_text is None:
            continue
        if versions and versions[-1].schema_text == schema_text:
            versions[-1] = replace(versions[-1], sha=sha, contract=contract)
        else:
            versions.append(PriorVersion(len(versions) + 1, sha, schema_text, contract))
        tree = git(repo, "rev-parse", f"{sha}:{contract_dir.as_posix()}").strip()
        if not trees or trees[-1] != tree:
            trees.append(tree)
            revisions.append(DirRevision(len(versions), sha, contract_dir))
    return History(versions, revisions)


def contracts_at(repo: Path, sha: str) -> Iterator[tuple[Path, dict]]:
    """Every contract dir in the tree of `sha` with its parsed contract.yaml."""
    listing = git(repo, "ls-tree", "-r", "-z", "--name-only", sha, "--", "contracts/")
    for name in sorted(n for n in listing.split("\0") if CONTRACT_FILE.fullmatch(n)):
        yield Path(name).parent, yaml.safe_load(blob(repo, sha, Path(name)) or "{}")


def _snapshots(repo: Path, ref: str, subject: str) -> Iterator[tuple[str, Path, dict]]:
    log = git(repo, "log", "--first-parent", "--reverse", "--format=%H", ref, "--", "contracts/")
    for sha in log.split():
        for contract_dir, contract in contracts_at(repo, sha):
            if custom(contract).get("registrySubject") == subject:
                yield sha, contract_dir, contract

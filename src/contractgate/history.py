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
    skipped: dict[Path, str]  # contract.yaml path -> first sha where it was not a valid contract


def subject_history(repo: Path, ref: str, subject: str) -> History:
    """First-parent history of `ref` for every contract dir that declared `subject`."""
    require_full_clone(repo)
    versions: list[PriorVersion] = []
    revisions: list[DirRevision] = []
    trees: list[str] = []
    skipped: dict[Path, str] = {}
    for sha, contract_dir, contract in _snapshots(repo, ref, subject):
        if contract is None or not isinstance(custom(contract).get("schemaFile"), str):
            skipped.setdefault(contract_dir / "contract.yaml", sha)
            continue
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
    return History(versions, revisions, skipped)


def contracts_at(repo: Path, sha: str) -> Iterator[tuple[Path, dict | None]]:
    """Every contract dir in the tree of `sha` with its contract.yaml, None if not valid."""
    listing = git(repo, "ls-tree", "-r", "-z", "--name-only", sha, "--", "contracts/")
    for name in sorted(n for n in listing.split("\0") if CONTRACT_FILE.fullmatch(n)):
        yield Path(name).parent, contract_doc(blob(repo, sha, Path(name)) or "")


def contract_doc(text: str) -> dict | None:
    """A contract mapping whose customProperties is a list of property entries, else None."""
    doc = _parsed(text)
    if not isinstance(doc, dict) or not _list_of_mappings(doc.get("customProperties")):
        return None
    return doc if all("property" in p for p in doc.get("customProperties") or []) else None


def consumers_doc(text: str | None) -> dict | None:
    """A consumers mapping whose consumers is a list of mappings ({} if absent), else None."""
    doc = _parsed(text or "{}")
    return doc if isinstance(doc, dict) and _list_of_mappings(doc.get("consumers")) else None


def _list_of_mappings(value: object) -> bool:
    return isinstance(value or [], list) and all(isinstance(v, dict) for v in value or [])


def _parsed(text: str) -> object:
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError:
        return None


def _snapshots(repo: Path, ref: str, subject: str) -> Iterator[tuple[str, Path, dict | None]]:
    log = git(repo, "log", "--first-parent", "--reverse", "--format=%H", ref, "--", "contracts/")
    for sha in log.split():
        for contract_dir, contract in contracts_at(repo, sha):
            if contract is None or custom(contract).get("registrySubject") == subject:
                yield sha, contract_dir, contract

from dataclasses import replace
from pathlib import Path

import yaml

from contractgate.git import blob, git, require_full_clone
from contractgate.lint import custom
from contractgate.report import GateInfraError, PriorVersion


def prior_versions(repo: Path, ref: str, contract_dir: Path) -> list[PriorVersion]:
    require_full_clone(repo)
    contract_path = contract_dir / "contract.yaml"
    head_text = blob(repo, ref, contract_path)
    if head_text is None:
        return []
    schema_path = contract_dir / custom(yaml.safe_load(head_text))["schemaFile"]
    log = git(
        repo,
        "log",
        "--first-parent",
        "--reverse",
        "--format=%H",
        ref,
        "--",
        schema_path.as_posix(),
        contract_path.as_posix(),
    )
    if not log.split():
        raise GateInfraError(f"{contract_dir} exists at {ref} but has no history")
    versions: list[PriorVersion] = []
    for sha in log.split():
        schema_text, contract_text = blob(repo, sha, schema_path), blob(repo, sha, contract_path)
        if schema_text is None or contract_text is None:
            continue
        contract = yaml.safe_load(contract_text)
        if versions and versions[-1].schema_text == schema_text:
            versions[-1] = replace(versions[-1], sha=sha, contract=contract)
        else:
            versions.append(PriorVersion(len(versions) + 1, sha, schema_text, contract))
    return versions

import argparse
import io
import json
import os
import subprocess
import tarfile
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

from contractgate.buf import buf_breaking, buf_build
from contractgate.git import blob, git, require_full_clone
from contractgate.history import (
    History,
    consumers_doc,
    contract_doc,
    contracts_at,
    subject_history,
)
from contractgate.lint import ODCS_SCHEMA, consumers_file, custom, lint, schema_format
from contractgate.registry import DEFAULT_REGISTRY, registry_check
from contractgate.report import (
    OUTCOMES,
    STEPS,
    Finding,
    GateInfraError,
    GateReport,
    PriorVersion,
    StepRun,
    exit_code,
    render,
    to_json,
)
from contractgate.resolve import resolve
from contractgate.semantic import affected, semantic_diff

DIRECTIONS = {
    "NONE": set(),
    "BACKWARD": {"backward"},
    "FORWARD": {"forward"},
    "FULL": {"backward", "forward"},
}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="contractgate check")
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--subject-prefix", default="gate-", help="throwaway registry subject prefix"
    )
    args = parser.parse_args(argv)
    started, clock = datetime.now(UTC), time.monotonic()
    steps: dict[str, int] = {}
    shas = {"base": args.base, "head": args.head}
    try:
        require_full_clone(args.repo)
        shas = {k: git(args.repo, "rev-parse", f"{v}^{{commit}}").strip() for k, v in shas.items()}
        findings, hit = _gate(
            args.repo,
            base=shas["base"],
            head=shas["head"],
            registry_url=os.environ.get("REGISTRY_URL", DEFAULT_REGISTRY),
            subject_prefix=args.subject_prefix,
            steps=steps,
            today=started.date(),
        )
    except (GateInfraError, OSError) as e:  # OSError: a missing tool such as npx or git
        findings, hit = [Finding("INFRA", "", "infra", str(e))], []
    code = exit_code(findings)
    report = GateReport(
        OUTCOMES[code],
        code,
        shas["base"],
        shas["head"],
        started.isoformat(),
        int((time.monotonic() - clock) * 1000),
        [StepRun(s, s in steps, steps.get(s, 0)) for s in STEPS],
        findings,
        hit,
    )
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "gate-report.json").write_text(to_json(report))
    (args.out / "gate-comment.md").write_text(render(report))
    print(f"contractgate check: {report.outcome}, {len(findings)} findings, exit {code}")
    return code


@contextmanager
def _step(steps: dict[str, int], name: str) -> Iterator[None]:
    start = time.monotonic()
    try:
        yield
    finally:
        steps[name] = steps.get(name, 0) + int((time.monotonic() - start) * 1000)


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text()) if path.exists() else {}


def _gate(
    repo: Path,
    *,
    base: str,
    head: str,
    registry_url: str,
    subject_prefix: str,
    steps: dict[str, int],
    today: date,
) -> tuple[list[Finding], list[dict]]:
    with TemporaryDirectory() as tmp:
        head_root = Path(tmp)
        _export(repo, head, head_root)
        dirs = sorted(
            p.parent.relative_to(head_root) for p in head_root.glob("contracts/*/v*/contract.yaml")
        )
        changed = {
            Path(*Path(name).parts[:3])
            for name in git(
                repo,
                "diff",
                "-z",
                "--name-only",
                "--no-renames",
                f"{base}...{head}",
                "--",
                "contracts/",
            ).split("\0")
            if len(Path(name).parts) >= 4
        }
        with _step(steps, "lint"):
            findings = _lint_all(repo, base, head_root, dirs, changed, today)
        if any(f.failure_class != "info" for f in findings):
            return findings, []
        hit: list[dict] = []
        for contract_dir in [d for d in dirs if d in changed]:
            found, rows = _gate_contract(
                repo,
                head_root / contract_dir,
                base=base,
                head=head,
                registry_url=registry_url,
                subject_prefix=subject_prefix,
                steps=steps,
            )
            findings += [f for f in found if f.failure_class != "info" or f not in findings]
            hit += rows
        return findings, hit


def _export(repo: Path, ref: str, dest: Path) -> None:
    done = subprocess.run(
        ["git", "-C", str(repo), "archive", "--format=tar", ref, "--", "contracts"],
        capture_output=True,
    )
    if done.returncode != 0:
        raise GateInfraError(f"git archive {ref}: {done.stderr.decode().strip()}")
    with tarfile.open(fileobj=io.BytesIO(done.stdout)) as tar:
        tar.extractall(dest, filter="data")


def _lint_all(
    repo: Path, base: str, head_root: Path, dirs: list[Path], changed: set[Path], today: date
) -> list[Finding]:
    odcs = json.loads(ODCS_SCHEMA.read_text())
    base_contracts = dict(contracts_at(repo, base))
    base_dirs = {custom(c).get("registrySubject"): d for d, c in base_contracts.items() if c}
    findings: list[Finding] = []
    for contract_dir in dirs:
        head = contract_doc((head_root / contract_dir / "contract.yaml").read_text()) or {}
        # a moved dir is checked against the base dir that declared its subject
        base_dir = (
            contract_dir
            if contract_dir in base_contracts
            else base_dirs.get(custom(head).get("registrySubject"))
        )
        base_contract = base_contracts.get(base_dir)
        findings += lint(head_root / contract_dir, odcs, base_contract)
        if base_contract is not None and contract_dir in changed:
            findings += _consumer_drop(repo, base, head_root, contract_dir, base_dir)
    if findings:
        return findings
    findings = _shared_subjects(head_root, dirs) + _removed_subjects(
        repo, base, base_contracts, head_root, dirs, today
    )
    for contract_dir in sorted(changed & set(dirs)):
        if schema_format(_load(head_root / contract_dir / "contract.yaml")) == "protobuf":
            findings += buf_build(head_root, contract_dir)
    return findings


def _shared_subjects(head_root: Path, dirs: list[Path]) -> list[Finding]:
    by_subject: dict[str, list[str]] = {}
    for d in dirs:
        subject = custom(_load(head_root / d / "contract.yaml"))["registrySubject"]
        by_subject.setdefault(subject, []).append(str(d))
    return [
        Finding("L14", "", "lint", f"{s} is declared by {names}")
        for s, names in sorted(by_subject.items())
        if len(names) > 1
    ]


def _removed_subjects(
    repo: Path,
    base: str,
    base_contracts: dict[Path, dict | None],
    head_root: Path,
    dirs: list[Path],
    today: date,
) -> list[Finding]:
    declared = {custom(_load(head_root / d / "contract.yaml")).get("registrySubject") for d in dirs}
    findings: list[Finding] = []
    for d, contract in base_contracts.items():
        if contract is None:
            if d not in dirs:
                findings.append(
                    _info(f"{d}/contract.yaml at base is not a valid contract: removed")
                )
            continue
        subject = custom(contract).get("registrySubject")
        if subject in declared:
            continue
        consumers = consumers_doc(blob(repo, base, d / consumers_file(contract)))
        if consumers is None:
            findings.append(_info(f"{d}: base consumers file is not valid, removal not checked"))
        elif not _retired(contract, consumers, today):
            message = f"{d}: subject {subject} removed before its sunsetDate and consumer migration"
            findings.append(Finding("L15", str(d), "lint", message, old=subject))
    return findings


def _retired(contract: dict, consumers: dict, today: date) -> bool:
    """Design section 7: sunsetDate reached and every external consumer carries migrated_to."""
    try:
        sunset = date.fromisoformat(str(custom(contract).get("sunsetDate")))
    except ValueError:
        return False
    return sunset <= today and all(
        c.get("migrated_to") or c.get("internal") for c in consumers.get("consumers") or []
    )


def _info(message: str) -> Finding:
    return Finding("INFO", "", "info", message)


def _consumer_drop(
    repo: Path, base: str, head_root: Path, contract_dir: Path, base_dir: Path
) -> list[Finding]:
    head_dir = head_root / contract_dir

    def at_base(name: str) -> str | None:
        return blob(repo, base, base_dir / name)

    head_contract = _load(head_dir / "contract.yaml")
    base_file = consumers_file(contract_doc(at_base("contract.yaml") or "") or {})
    base_consumers = consumers_doc(at_base(base_file)) or {}
    head_consumers = _load(head_dir / consumers_file(head_contract))
    head_ids = {c["id"] for c in head_consumers.get("consumers") or []}
    kept = [c for c in base_consumers.get("consumers") or [] if c["id"] in head_ids]
    if len(kept) == len(base_consumers.get("consumers") or []):
        return []
    schema_file = custom(head_contract)["schemaFile"]
    unchanged = (
        kept == head_consumers.get("consumers")
        and {k: v for k, v in base_consumers.items() if k != "consumers"}
        == {k: v for k, v in head_consumers.items() if k != "consumers"}
        and all(at_base(n) == (head_dir / n).read_text() for n in ("contract.yaml", schema_file))
    )
    if unchanged:
        return []
    message = f"{contract_dir}: a PR that drops a consumer must change nothing else"
    return [Finding("L12", str(contract_dir), "lint", message)]


def _gate_contract(
    repo: Path,
    head_dir: Path,
    *,
    base: str,
    head: str,
    registry_url: str,
    subject_prefix: str,
    steps: dict[str, int],
) -> tuple[list[Finding], list[dict]]:
    contract = _load(head_dir / "contract.yaml")
    props = custom(contract)
    with _step(steps, "format"):
        fmt = schema_format(contract)
    with _step(steps, "history"):
        history = subject_history(repo, base, props["registrySubject"])
    prior = history.versions
    new = PriorVersion(len(prior) + 1, head, (head_dir / props["schemaFile"]).read_text(), contract)
    mode = custom(prior[-1].contract)["compatibility"] if prior else props["compatibility"]
    findings: list[Finding] = []
    if prior and fmt == "avro":
        with _step(steps, "REG"):
            findings += registry_check(
                registry_url,
                subject_prefix + props["registrySubject"],
                mode,
                prior,
                new.schema_text,
            )
        with _step(steps, "RES"):
            findings += [
                f for f in resolve(prior, new.schema_text) if _in_scope(f, mode, len(prior))
            ]
    if prior and fmt == "protobuf":
        with _step(steps, "BUF"):
            findings += buf_breaking(repo, history.dir_revisions, head_dir)
    base_consumers = _base_consumers(repo, history)
    with _step(steps, "semantic"):
        seen: set[tuple] = set()
        for version in reversed(prior):
            for f in semantic_diff(version, new, base_consumers):
                if (key := (f.check, f.field, f.direction, f.old, f.new)) not in seen:
                    seen.add(key)
                    findings.append(f)
    findings = [replace(f, contract=contract["id"]) for f in findings]
    with _step(steps, "affected"):
        rows = affected(findings, base_consumers, _load(head_dir / consumers_file(contract)))
    notes = [
        _info(f"history skips {path} at {sha}: not a valid contract, so never a version")
        for path, sha in history.skipped.items()
    ]
    return findings + notes, rows


def _base_consumers(repo: Path, history: History) -> dict:
    """Consumers of the subject's latest base snapshot, wherever its directory was then."""
    if not history.versions:
        return {}
    latest = history.dir_revisions[-1]
    name = consumers_file(history.versions[-1].contract)
    return consumers_doc(blob(repo, latest.sha, latest.contract_dir / name)) or {}


def _in_scope(finding: Finding, mode: str, latest: int) -> bool:
    transitive = mode.endswith("_TRANSITIVE")
    return finding.direction in DIRECTIONS[mode.removesuffix("_TRANSITIVE")] and (
        transitive or finding.baseline_version == latest
    )

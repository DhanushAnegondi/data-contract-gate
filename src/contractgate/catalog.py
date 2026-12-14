import argparse
import json
import shutil
from collections.abc import Sequence
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

from contractgate.check import main as check_main
from contractgate.git import git
from contractgate.lint import major


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="contractgate catalog")
    parser.add_argument("cases", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.out.resolve().is_relative_to(args.cases.resolve()):
        print("catalog: refused, --out must be outside the frozen case tree")
        return 1
    case_files = sorted(args.cases.glob("*/case.yaml"))
    if not case_files:
        print(f"catalog: no */case.yaml under {args.cases}")
        return 2
    rows = [_score(case.parent) for case in case_files]
    tally = {
        "tp": sum(r["label"] == r["predicted"] == "breaking" for r in rows),
        "tn": sum(r["label"] == r["predicted"] == "safe" for r in rows),
        "fp": sum(r["label"] == "safe" and r["predicted"] == "breaking" for r in rows),
        "fn": sum(r["label"] == "breaking" and r["predicted"] == "safe" for r in rows),
        "errors": sum(r["predicted"] == "error" for r in rows),
    }
    unfired = [
        r["id"]
        for r in rows
        if r["label"] == "breaking" and r["expect_check"] not in r["checks_fired"]
    ]
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "score.json").write_text(json.dumps({**tally, "cases": rows}, indent=2))
    print(f"catalog: {tally}, breaking cases missing their expect_check: {unfired}")
    return 0 if tally["fp"] == tally["fn"] == tally["errors"] == 0 and not unfired else 1


def _score(case_dir: Path) -> dict:
    meta = yaml.safe_load((case_dir / "case.yaml").read_text())
    row = {"id": meta["id"], "label": meta["label"], "expect_check": meta.get("expect_check")}
    try:
        code, report = _run_case(case_dir, meta["id"])
    except Exception as e:  # noqa: BLE001 - one broken case scores as an error, never aborts the run
        print(f"catalog: {meta['id']} crashed: {e!r}")
        return {**row, "predicted": "error", "exit": None, "checks_ran": [], "checks_fired": []}
    return {
        **row,
        "predicted": {0: "safe", 1: "breaking"}.get(code, "error"),
        "exit": code,
        "checks_ran": [s["step"] for s in report["steps"] if s["ran"]],
        "checks_fired": sorted({f["check"] for f in report["findings"]}),
    }


def _run_case(case_dir: Path, case_id: str) -> tuple[int, dict]:
    with TemporaryDirectory() as tmp:
        repo, out = Path(tmp) / "repo", Path(tmp) / "out"
        base, head = _build_repo(case_dir, repo)
        argv = ["--repo", str(repo), "--base", base, "--head", head, "--out", str(out)]
        code = check_main([*argv, "--subject-prefix", f"catalog-{case_id}-"])
        return code, json.loads((out / "gate-report.json").read_text())


def _build_repo(case_dir: Path, repo: Path) -> tuple[str, str]:
    versions = sorted((case_dir / "versions").iterdir(), key=lambda p: (len(p.name), p.name))
    first = yaml.safe_load((versions[0] / "contract.yaml").read_text())
    target = repo / "contracts" / "case" / f"v{major(first)}"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    for version in versions:
        _commit(repo, version, target, case_dir / "consumers.yaml")
    base = git(repo, "rev-parse", "HEAD").strip()
    git(repo, "checkout", "-q", "-b", "head")
    _commit(repo, case_dir / "head", target, case_dir / "consumers.yaml")
    return base, git(repo, "rev-parse", "HEAD").strip()


def _commit(repo: Path, source: Path, target: Path, shared_consumers: Path) -> None:
    shutil.rmtree(target, ignore_errors=True)
    # copy2 keeps the source mtime: a same-size edit then looks unchanged to git's stat cache
    shutil.copytree(source, target, copy_function=shutil.copy)
    if shared_consumers.exists() and not (target / "consumers.yaml").exists():
        shutil.copy(shared_consumers, target / "consumers.yaml")
    git(repo, "add", "-A")
    git(
        repo,
        "-c",
        "user.name=catalog",
        "-c",
        "user.email=catalog@localhost",
        "commit",
        "-qm",
        source.name,
    )

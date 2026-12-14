import subprocess
from pathlib import Path

from contractgate.report import GateInfraError


def git(repo: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
    if done.returncode != 0:
        # some failures (e.g. "nothing to commit") are printed on stdout only
        raise GateInfraError(f"git {' '.join(args)}: {(done.stderr or done.stdout).strip()}")
    return done.stdout


def blob(repo: Path, ref: str, path: Path) -> str | None:
    done = subprocess.run(
        ["git", "-C", str(repo), "show", f"{ref}:{path.as_posix()}"], capture_output=True, text=True
    )
    return done.stdout if done.returncode == 0 else None


def require_full_clone(repo: Path) -> None:
    if git(repo, "rev-parse", "--is-shallow-repository").strip() == "true":
        raise GateInfraError(f"{repo} is a shallow clone: check out with fetch-depth 0")

import json
import re
import subprocess
from pathlib import Path

from contractgate.history import DirRevision
from contractgate.report import Finding, GateInfraError

BUF = ["npx", "-y", "@bufbuild/buf@1.76.0"]
BUF_FOUND_BREAKING = 100
# FILE alone fails a delete even with `reserved` (probe 2026-12-14); design s6 step 7 wants it safe
BUF_CONFIG = json.dumps(
    {
        "version": "v2",
        "breaking": {
            "use": [
                "FILE",
                "FIELD_NO_DELETE_UNLESS_NUMBER_RESERVED",
                "FIELD_NO_DELETE_UNLESS_NAME_RESERVED",
            ],
            "except": ["FIELD_NO_DELETE"],
        },
    }
)
FIELD_NAME = re.compile(r'with name "(\w+)"')


def buf_breaking(repo: Path, revisions: list[DirRevision], head_dir: Path) -> list[Finding]:
    out = []
    for version in revisions:
        against = (
            f"{repo.resolve()}/.git#ref={version.sha},subdir={version.contract_dir.as_posix()}"
        )
        done = subprocess.run(
            [
                *BUF,
                "breaking",
                ".",
                "--against",
                against,
                "--config",
                BUF_CONFIG,
                "--error-format",
                "json",
            ],
            cwd=head_dir,
            capture_output=True,
            text=True,
        )
        if done.returncode not in (0, BUF_FOUND_BREAKING):
            raise GateInfraError(f"buf breaking against {version.sha}: {done.stderr.strip()[:300]}")
        for line in done.stdout.splitlines():
            annotation = json.loads(line)
            name = FIELD_NAME.search(annotation["message"])
            out.append(
                Finding(
                    "BUF",
                    "",
                    name.group(1) if name else None,
                    None,
                    version.version,
                    "breaking",
                    None,
                    None,
                    f"{annotation['type']}: {annotation['message']}",
                )
            )
    return out

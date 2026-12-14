import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Literal

MARKER = "<!-- contract-gate -->"
OUTCOMES = {0: "pass", 1: "breaking", 2: "lint", 3: "infra"}
STEPS = ("format", "lint", "history", "REG", "RES", "BUF", "semantic", "affected")


class GateInfraError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class PriorVersion:
    version: int
    sha: str
    schema_text: str
    contract: dict


@dataclass(frozen=True, slots=True)
class Finding:
    check: str
    contract: str
    field: str | None
    direction: Literal["backward", "forward", "both"] | None
    baseline_version: int | None
    failure_class: Literal["breaking", "lint", "infra"]
    old: str | None
    new: str | None
    message: str


@dataclass(frozen=True, slots=True)
class StepRun:
    step: str
    ran: bool
    duration_ms: int


@dataclass(frozen=True, slots=True)
class GateReport:
    outcome: Literal["pass", "breaking", "lint", "infra"]
    exit: int
    base_sha: str
    head_sha: str
    started_at: str
    duration_ms: int
    steps: list[StepRun]
    findings: list[Finding]
    affected: list[dict]


def exit_code(findings: Sequence[Finding]) -> int:
    classes = {f.failure_class for f in findings}
    return next(
        (code for code, cls in ((3, "infra"), (2, "lint"), (1, "breaking")) if cls in classes), 0
    )


def to_json(report: GateReport) -> str:
    data = asdict(report)
    for finding in data["findings"]:
        finding["class"] = finding.pop("failure_class")
    return json.dumps(data, indent=2)


def render(report: GateReport) -> str:
    return ""

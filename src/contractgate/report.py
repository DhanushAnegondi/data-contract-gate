import dataclasses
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
    field: str | None = dataclasses.field(default=None, kw_only=True)
    direction: Literal["backward", "forward", "both"] | None = dataclasses.field(
        default=None, kw_only=True
    )
    baseline_version: int | None = dataclasses.field(default=None, kw_only=True)
    failure_class: Literal["breaking", "lint", "infra", "info"]
    old: str | None = dataclasses.field(default=None, kw_only=True)
    new: str | None = dataclasses.field(default=None, kw_only=True)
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
    lines = [
        MARKER,
        f"## Contract gate: {report.outcome} (exit {report.exit})",
        "",
        f"base `{report.base_sha[:12]}` head `{report.head_sha[:12]}`, {report.duration_ms} ms",
    ]
    if report.findings:
        lines += ["", "| check | contract | field | direction | vs version | class | message |"]
        lines += ["|---|---|---|---|---|---|---|"]
        lines += [
            f"| {f.check} | {f.contract} | {f.field or ''} | {f.direction or ''} "
            f"| {f.baseline_version or ''} | {f.failure_class} | {_cell(f.message)} |"
            for f in report.findings
        ]
    if report.affected:
        lines += ["", "Affected consumers:", "", "| consumer | owner | contact | fields | reason |"]
        lines += ["|---|---|---|---|---|"]
        lines += [
            f"| {a['id']} | {a['owner']} | {a['contact']} | {', '.join(a['fields_hit'])} "
            f"| {a['reason']} |"
            for a in report.affected
        ]
    if report.outcome == "breaking":
        lines += [
            "",
            "Required path: leave this version unchanged and publish a new major (v2) by "
            "expand and contract (design section 7).",
        ]
    return "\n".join(lines) + "\n"


def _cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ")

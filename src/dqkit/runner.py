import argparse
import importlib.util
import json
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

SAMPLE_ROWS = 5
MAX_ROWS = 1000
SEVERITIES = ("warn", "error")
CRASHED = -1


@dataclass(frozen=True, slots=True)
class Check:
    id: str
    severity: Literal["warn", "error"]
    kind: Literal["sql", "py"]
    path: Path


def discover(checks_dir: Path) -> list[Check]:
    checks: dict[str, Check] = {}
    for path in sorted(Path(checks_dir).iterdir()):
        if path.suffix not in (".sql", ".py") or path.name.startswith("_"):
            continue
        check_id, _, severity = path.stem.rpartition(".")
        if not check_id or severity not in SEVERITIES:
            raise ValueError(f"{path.name}: expected <id>.<warn|error>{path.suffix}")
        if check_id in checks:
            raise ValueError(
                f"{path.name}: id {check_id} is already defined by {checks[check_id].path.name}"
            )
        checks[check_id] = Check(check_id, severity, path.suffix[1:], path)
    return list(checks.values())


def violating_rows(conn: psycopg.Connection, check: Check) -> list[dict]:
    if check.kind == "sql":
        with conn.cursor(row_factory=dict_row) as cursor:
            return cursor.execute(check.path.read_text()).fetchmany(MAX_ROWS)
    spec = importlib.util.spec_from_file_location(f"dq_check_{check.id}", check.path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.check(conn)[:MAX_ROWS]


def run(conn: psycopg.Connection, checks: Sequence[Check], run_id: UUID) -> list[tuple[Check, int]]:
    results = []
    for check in checks:
        try:
            with conn.transaction(force_rollback=True):
                conn.execute("set local statement_timeout = '30s'")
                rows = violating_rows(conn, check)
            status, count, sample = ("fail" if rows else "pass"), len(rows), rows[:SAMPLE_ROWS]
        except Exception as exc:  # noqa: BLE001 - a crashing check is recorded as error, the run goes on
            status, count, sample = "error", CRASHED, [{"error": f"{type(exc).__name__}: {exc}"}]
        conn.execute(
            "insert into dq_result (run_id, check_id, ran_at, status, violations, sample)"
            " values (%s, %s, clock_timestamp(), %s, %s, %s)",
            (
                run_id,
                check.id,
                status,
                max(count, 0),
                Jsonb(sample, dumps=lambda o: json.dumps(o, default=str)) if sample else None,
            ),
        )
        results.append((check, count))
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dqkit")
    parser.add_argument("command", choices=["run"])
    parser.add_argument("--checks-dir", default=os.environ.get("DQ_CHECKS_DIR"))
    parser.add_argument("--only")
    args = parser.parse_args(argv)
    if not args.checks_dir:
        parser.error("--checks-dir or DQ_CHECKS_DIR is required")
    try:
        checks = [c for c in discover(Path(args.checks_dir)) if args.only in (None, c.id)]
    except (ValueError, OSError) as exc:
        print(f"dqkit: {exc}")
        return 2
    if not checks:
        parser.error("no checks selected")
    if not os.environ.get("PG_DSN"):
        parser.error("PG_DSN is required")
    search_path = os.environ.get("DQ_SEARCH_PATH", "").replace(" ", "")
    options = f"-c search_path={search_path}" if search_path else None
    try:
        with psycopg.connect(os.environ["PG_DSN"], autocommit=True, options=options) as conn:
            results = run(conn, checks, uuid4())
    except psycopg.Error as exc:
        print(f"dqkit: {exc}")
        return 2
    for check, count in results:
        status = "error" if count < 0 else "fail" if count else "pass"
        print(f"{status} {check.severity} {check.id} {max(count, 0)}")
    if any(count < 0 for _, count in results):
        return 2
    return int(any(c.severity == "error" and n > 0 for c, n in results))

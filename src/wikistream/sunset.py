import argparse
import os
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime

import psycopg
import yaml

from wikistream.schemas import load_contract, v1_dir

WARN_DAYS = 7
STAGES = ("validator",)
HEARTBEAT_HOURS = 24


@dataclass(frozen=True, slots=True)
class Notice:
    severity: str
    subject: str
    owner: str
    message: str
    dedup_key: str


def sunset_notices(
    contract: str, oncall: str, sunset: date, today: date, consumers: list[dict], seen: set[str]
) -> list[Notice]:
    days = (sunset - today).days
    declared = {c["id"] for c in consumers}
    strangers = [
        Notice(
            "warn",
            f"{contract}:{id}",
            oncall,
            f"{id} read v1 in the last {HEARTBEAT_HOURS} h and is not in consumers.yaml",
            f"sunset:{contract}:{id}:{today}:undeclared",
        )
        for id in sorted(seen - declared)
    ]
    if days > WARN_DAYS:
        return strangers
    severity = "warn" if days >= 1 else "page"
    when = f"in {days} days" if days >= 1 else f"since {sunset}"
    return strangers + [
        Notice(
            severity,
            f"{contract}:{c['id']}",
            owner,
            f"{c['id']} read v1 in the last {HEARTBEAT_HOURS} h; v1 sunset {when} ({sunset})",
            f"sunset:{contract}:{c['id']}:{today}:{owner}",
        )
        for c in consumers
        if c["id"] in seen and not c.get("internal")
        for owner in sorted({c["contact"]} if days >= 1 else {c["contact"], oncall})
    ]


def retire_refusals(sunset: date, today: date, consumers: list[dict]) -> list[str]:
    before = [f"before sunset {sunset}"] if today < sunset else []
    return before + [
        f"{c['id']} lacks migrated_to: 2"
        for c in consumers
        if not c.get("internal") and c.get("migrated_to") != 2
    ]


def load_v1(contract_id: str) -> tuple[str, date, list[dict]]:
    contract, props = load_contract(v1_dir())
    if contract["id"] != contract_id:
        raise ValueError(f"contract {contract_id} is not {contract['id']}")
    team = {p["property"]: p["value"] for p in contract["team"]["customProperties"]}
    consumers = yaml.safe_load((v1_dir() / props["consumersFile"]).read_text())["consumers"]
    return team["oncall"], date.fromisoformat(str(props["sunsetDate"])), consumers


def _notify(conn, notices: Sequence[Notice], check_id: str) -> None:
    conn.cursor().executemany(
        "insert into ops.alert (at, source, check_id, severity, subject, owner, message, dedup_key)"
        " values (now(), 'sunset', %s, %s, %s, %s, %s, %s) on conflict (dedup_key) do nothing",
        [(check_id, n.severity, n.subject, n.owner, n.message, n.dedup_key) for n in notices],
    )


def _today(text: str | None) -> date:
    return date.fromisoformat(text) if text else datetime.now(UTC).date()


def seen_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream consumer-seen")
    parser.add_argument("--id", required=True)
    parser.add_argument("--contract", required=True)
    parser.add_argument("--major", required=True, type=int)
    args = parser.parse_args(argv)
    with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
        conn.execute(
            "insert into ops.consumer_version (consumer_id, contract, major, last_seen_at)"
            " values (%s, %s, %s, now()) on conflict (consumer_id, contract, major)"
            " do update set last_seen_at = excluded.last_seen_at",
            (args.id, args.contract, args.major),
        )
    return 0


def check_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream sunset-check")
    parser.add_argument("--contract", required=True)
    parser.add_argument("--today")
    args = parser.parse_args(argv)
    try:
        oncall, sunset, consumers = load_v1(args.contract)
        today = _today(args.today)
    except (KeyError, OSError, ValueError) as e:
        print(f"sunset-check: config: {e}")
        return 2
    with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
        seen = {
            r[0]
            for r in conn.execute(
                "select consumer_id from ops.consumer_version where contract = %s and major = 1"
                " and last_seen_at >= now() - make_interval(hours => %s)"
                " and consumer_id <> all(%s)",
                (args.contract, HEARTBEAT_HOURS, list(STAGES)),
            )
        }
        notices = sunset_notices(args.contract, oncall, sunset, today, consumers, seen)
        _notify(conn, notices, "sunsetDate")
    print(f"sunset-check: {len(notices)} notices, sunset {sunset}, today {today}")
    return 0


def retire_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream retire")
    parser.add_argument("--contract", required=True)
    parser.add_argument("--major", required=True, type=int, choices=[1])
    parser.add_argument("--today")
    args = parser.parse_args(argv)
    try:
        oncall, sunset, consumers = load_v1(args.contract)
        today = _today(args.today)
    except (KeyError, OSError, ValueError) as e:
        print(f"retire: config: {e}")
        return 2
    reasons = retire_refusals(sunset, today, consumers)
    if reasons:
        print("retire: refused: " + "; ".join(reasons))
        return 1
    message = (
        f"v{args.major} of {args.contract} retired for external readers; set status: retired by PR"
    )
    with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
        _notify(
            conn,
            [
                Notice(
                    "info", args.contract, oncall, message, f"retire:{args.contract}:v{args.major}"
                )
            ],
            "retire",
        )
    print(f"retire: {message}")
    return 0

import argparse
import os
import re
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import psycopg

from obskit import (
    Alert,
    Result,
    alert,
    dlq_age,
    dlq_depth,
    freshness,
    gap_count,
    missing_values,
    null_rate,
    record,
    resolve,
    violation_rate,
)
from wikistream.landing import MS_HOUR
from wikistream.schemas import load_contract, v1_dir

POLL_S = 60
WINDOW = timedelta(minutes=5)
NEWEST_LOOKBACK = timedelta(days=1)
GAP_LOOKBACK_HOURS = 48
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86_400}
DLQ_DEPTH_MAX = 1_000
OWNER = "platform-obs"
CLEAN = "rc.clean"
MART = "mart.wiki_hourly"
SEVERITY = {
    "freshness": "page",
    "null_rate": "warn",
    "violation_rate": "warn",
    "dlq_depth": "warn",
    "dlq_age": "page",
    "gaps": "page",
    "missing_values": "page",
}


@dataclass(frozen=True, slots=True)
class Limits:
    freshness_s: int
    null_user_pct: float
    violation_warn_pct: float
    dlq_triage_s: int
    final_after_ms: int


def limits(contract: dict) -> Limits:
    sla = {s["property"]: s for s in contract["slaProperties"]}
    user = next(p for t in contract["schema"] for p in t["properties"] if p["name"] == "user")
    nulls = next(q for q in user["quality"] if q["metric"] == "nullValues")
    return Limits(
        _seconds(sla["latency"]),
        float(nulls["mustBeLessOrEqualTo"]),
        float(sla["warnViolationRate"]["value"]),
        _seconds(sla["dlqTriage"]),
        _seconds(sla["timeOfAvailability"]) * 1000,
    )


def _seconds(sla: dict) -> int:
    after_hour = re.fullmatch(r"H\+(\d+(?:\.\d+)?)([smhd])", str(sla["value"]))
    value, unit = after_hour.groups() if after_hour else (sla["value"], sla["unit"])
    return round(float(value) * SECONDS[unit])


def _ms(moment: datetime) -> int:
    return (moment - EPOCH) // timedelta(milliseconds=1)


def collect(conn: psycopg.Connection, now: datetime, limit: Limits) -> list[Result]:
    now_ms = _ms(now)
    (newest,) = conn.execute(
        "select max(value) from ops.metric"
        " where name = 'max_produced_at_ms' and at > %s and at <= %s",
        (now - NEWEST_LOOKBACK, now),
    ).fetchone()
    nulls, clean = conn.execute(
        "select coalesce(sum(value) filter (where name = 'null_user_rows'), 0),"
        " coalesce(sum(value) filter (where name = 'clean_rows'), 0)"
        " from ops.metric where name in ('null_user_rows', 'clean_rows')"
        " and at > %s and at <= %s",
        (now - WINDOW, now),
    ).fetchone()
    n_dlq, n_in = conn.execute(
        "select coalesce(sum(n_dlq), 0), coalesce(sum(n_in), 0) from ops.stream_commit"
        " where stream = 'rc.raw' and committed_at > %s and committed_at <= %s",
        (now - WINDOW, now),
    ).fetchone()
    depth, oldest = conn.execute(
        "select count(*), min(failed_at) from ops.dlq_index where triage is null"
    ).fetchone()
    oldest_ms = None if oldest is None else _ms(oldest)
    return [
        freshness(CLEAN, None if newest is None else int(newest), now_ms, limit.freshness_s),
        null_rate("user", int(nulls), int(clean), limit.null_user_pct),
        violation_rate("validator", int(n_dlq), int(n_in), limit.violation_warn_pct),
        dlq_depth("rc.dlq", depth, DLQ_DEPTH_MAX),
        dlq_age("rc.dlq", oldest_ms, now_ms, limit.dlq_triage_s),
        *_hourly_mart(conn, now_ms, limit.final_after_ms),
    ]


def _hourly_mart(conn, now_ms: int, final_after_ms: int) -> list[Result]:
    last_final_due = (now_ms - final_after_ms - 1) // MS_HOUR
    since = datetime.fromtimestamp((last_final_due - GAP_LOOKBACK_HOURS) * 3600, UTC)
    rows = conn.execute(
        "select extract(epoch from hour)::bigint / 3600 as hour_no, bool_and(final)"
        " from mart.wiki_hourly where hour >= %s group by hour_no",
        (since,),
    ).fetchall()
    final = {str(h) for h, is_final in rows if is_final}
    return [
        gap_count(MART, [(h, h + 1) for h, _ in rows]),
        missing_values(MART, {str(last_final_due)}, final),
    ]


def publish(conn: psycopg.Connection, results: list[Result], webhook_url: str | None = None) -> int:
    raised = 0
    for r in results:
        key = f"monitor:{r.check_id}:{r.subject}:open"
        if r.ok:
            resolve(conn, key)
            continue
        message = f"{r.check_id} {r.subject}: {r.value:g} over limit {r.limit:g}"
        a = Alert(r.check_id, r.subject, SEVERITY[r.check_id], OWNER, message, key)
        raised += alert(conn, a, webhook_url)
    return raised


def cycle(
    conn: psycopg.Connection, now: datetime, limit: Limits, webhook_url: str | None = None
) -> None:
    results = collect(conn, now, limit)
    record(conn, results)
    publish(conn, results, webhook_url)
    conn.commit()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream monitor")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    dsn = os.environ.get("PG_DSN")
    if not dsn:
        print("PG_DSN is not set", file=sys.stderr)
        return 2
    try:
        limit = limits(load_contract(v1_dir())[0])
    except (KeyError, OSError, ValueError, StopIteration) as e:
        print(f"monitor: config: {e}", file=sys.stderr)
        return 2
    webhook_url = os.environ.get("ALERT_WEBHOOK_URL") or None
    try:
        with psycopg.connect(dsn) as conn:
            while True:
                cycle(conn, datetime.now(UTC), limit, webhook_url)
                if args.once:
                    return 0
                time.sleep(POLL_S)
    except psycopg.Error as exc:
        print(f"monitor stopped: {type(exc).__name__}", file=sys.stderr)
        return 3

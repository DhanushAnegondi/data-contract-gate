import argparse
import os
import sys
import time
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

POLL_S = 60
WINDOW = timedelta(minutes=5)
NEWEST_LOOKBACK = timedelta(days=1)
GAP_LOOKBACK_HOURS = 48
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MS_PER_HOUR = 3_600_000
HOURLY_FINAL_AFTER_MS = 75 * 60_000
# SLAs copied from the contract slaProperties; DLQ_DEPTH_MAX has no source, the owner sets it
FRESHNESS_MAX_S = 300
NULL_USER_MAX_PCT = 1.0
VIOLATION_WARN_PCT = 0.1
DLQ_TRIAGE_MAX_S = 86_400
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


def _ms(moment: datetime) -> int:
    return (moment - EPOCH) // timedelta(milliseconds=1)


def collect(conn: psycopg.Connection, now: datetime) -> list[Result]:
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
        freshness(CLEAN, None if newest is None else int(newest), now_ms, FRESHNESS_MAX_S),
        null_rate("user", int(nulls), int(clean), NULL_USER_MAX_PCT),
        violation_rate("validator", int(n_dlq), int(n_in), VIOLATION_WARN_PCT),
        dlq_depth("rc.dlq", depth, DLQ_DEPTH_MAX),
        dlq_age("rc.dlq", oldest_ms, now_ms, DLQ_TRIAGE_MAX_S),
        *_hourly_mart(conn, now_ms),
    ]


def _hourly_mart(conn, now_ms: int) -> list[Result]:
    last_final_due = (now_ms - HOURLY_FINAL_AFTER_MS - 1) // MS_PER_HOUR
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


def cycle(conn: psycopg.Connection, now: datetime, webhook_url: str | None = None) -> None:
    results = collect(conn, now)
    record(conn, results)
    publish(conn, results, webhook_url)
    conn.commit()


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="wikistream monitor")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    dsn = os.environ.get("PG_DSN")
    if not dsn:
        print("PG_DSN is not set", file=sys.stderr)
        return 2
    webhook_url = os.environ.get("ALERT_WEBHOOK_URL") or None
    try:
        with psycopg.connect(dsn) as conn:
            while True:
                cycle(conn, datetime.now(UTC), webhook_url)
                if args.once:
                    return 0
                time.sleep(POLL_S)
    except psycopg.Error as exc:
        print(f"monitor stopped: {type(exc).__name__}", file=sys.stderr)
        return 3

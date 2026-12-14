import argparse
import os
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

MS_HOUR = 3_600_000
FINAL_LAG_MS = 600_000
LOOP_S = 60
MEASURES = ("events", "edits", "new_pages", "bot_events", "distinct_editors", "bytes_delta")
UPSERT = (
    "insert into mart.wiki_hourly as t (wiki, hour, events, edits, new_pages, bot_events,"
    " distinct_editors, bytes_delta, final)"
    " values (%(wiki)s, %(hour)s, %(events)s, %(edits)s, %(new_pages)s, %(bot_events)s,"
    " %(distinct_editors)s, %(bytes_delta)s, %(final)s)"
    " on conflict (wiki, hour) do update set events = excluded.events, edits = excluded.edits,"
    " new_pages = excluded.new_pages, bot_events = excluded.bot_events,"
    " distinct_editors = excluded.distinct_editors, bytes_delta = excluded.bytes_delta,"
    " final = excluded.final,"
    " revision = t.revision + case when t.final then 1 else 0 end"
    " where (t.events, t.edits, t.new_pages, t.bot_events, t.distinct_editors, t.bytes_delta,"
    " t.final) is distinct from (excluded.events, excluded.edits, excluded.new_pages,"
    " excluded.bot_events, excluded.distinct_editors, excluded.bytes_delta, excluded.final)"
)
VANISHED = "delete from mart.wiki_hourly where hour = %s and wiki <> all(%s::text[])"


def is_final(hour_ms: int, watermark_ms: int) -> bool:
    return watermark_ms - FINAL_LAG_MS >= hour_ms + MS_HOUR


def _order(row: dict) -> tuple[int, int]:
    return row["src_offset"], row["produced_at_ms"]


def hourly_rows(table: pa.Table) -> list[dict]:
    kept: dict[str, dict] = {}
    for row in table.to_pylist():
        old = kept.get(row["event_id"])
        if old is None or _order(row) < _order(old):
            kept[row["event_id"]] = row
    wikis: dict[str, dict] = {}
    for row in kept.values():
        agg = wikis.setdefault(
            row["wiki"], {"wiki": row["wiki"], **dict.fromkeys(MEASURES, 0), "editors": set()}
        )
        agg["events"] += 1
        agg["edits"] += row["type"] == "edit"
        agg["new_pages"] += row["type"] == "new"
        agg["bot_events"] += bool(row["bot"])
        agg["bytes_delta"] += (row["length_new"] or 0) - (row["length_old"] or 0)
        if row["editor_key"] is not None:
            agg["editors"].add(row["editor_key"])
    return [
        {
            **{k: v for k, v in agg.items() if k != "editors"},
            "distinct_editors": len(agg["editors"]),
        }
        for _, agg in sorted(wikis.items())
    ]


def manifest_state(conn) -> tuple[int, int]:
    with conn.transaction():
        conn.execute("select pg_advisory_xact_lock(hashtext('ops.landing_file'))")
        return conn.execute(
            "select coalesce(max(file_id), 0),"
            " coalesce(max(least(max_event_ms, max_produced_at_ms)), 0) from ops.landing_file"
        ).fetchone()


def _ms(hour: datetime) -> int:
    return int(hour.timestamp()) * 1000


def _touched(conn, done: int, top: int, watermark: int) -> list[datetime]:
    new = conn.execute(
        "select distinct event_hour from ops.landing_file where file_id > %s and file_id <= %s",
        (done, top),
    ).fetchall()
    open_hours = conn.execute("select distinct hour from mart.wiki_hourly where not final")
    flipping = [h for (h,) in open_hours if is_final(_ms(h), watermark)]
    return sorted({h for (h,) in new} | set(flipping))


def run_once(conn, root: Path, hours: Sequence[datetime] | None = None) -> int:
    top, watermark = manifest_state(conn)
    (done,) = conn.execute(
        "select coalesce(max(value), 0) from ops.job_watermark where job = 'hourly'"
    ).fetchone()
    todo = _touched(conn, done, top, watermark) if hours is None else list(hours)
    plan = []
    for hour in todo:
        paths = [
            root / p
            for (p,) in conn.execute(
                "select path from ops.landing_file where event_hour = %s and file_id <= %s"
                " order by file_id",
                (hour, top),
            )
        ]
        if not paths:
            continue
        rows = hourly_rows(pq.read_table(paths, partitioning=None))
        plan.append((hour, is_final(_ms(hour), watermark), rows))
    with conn.transaction():
        for hour, final, rows in plan:
            conn.cursor().executemany(UPSERT, [{**r, "hour": hour, "final": final} for r in rows])
            conn.execute(VANISHED, (hour, [r["wiki"] for r in rows]))
        if hours is None and top > done:
            conn.execute(
                "insert into ops.job_watermark (job, value) values ('hourly', %s)"
                " on conflict (job) do update set value = excluded.value",
                (top,),
            )
    return len(plan)


def _hours(first: str, last: str) -> list[datetime]:
    start = datetime.fromisoformat(first).replace(tzinfo=UTC)
    end = datetime.fromisoformat(last).replace(tzinfo=UTC)
    return [
        start + timedelta(hours=n) for n in range(int((end - start).total_seconds() // 3600) + 1)
    ]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream hourly")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--from-hour")
    parser.add_argument("--to-hour")
    args = parser.parse_args(argv)
    if args.rebuild and not (args.from_hour and args.to_hour):
        parser.error("--rebuild needs --from-hour and --to-hour")
    hours = _hours(args.from_hour, args.to_hour) if args.rebuild else None
    root = Path(os.environ["LANDING_DIR"])
    while True:
        try:
            with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
                n = run_once(conn, root, hours)
            print(f"hourly: rebuilt {n} hours")
        except psycopg.OperationalError as e:
            print(f"hourly: transient {type(e).__name__}: {e}")
            if args.once or args.rebuild:
                return 3
        if args.once or args.rebuild:
            return 0
        time.sleep(LOOP_S)

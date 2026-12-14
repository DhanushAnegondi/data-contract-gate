import argparse
import os
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from wikistream.landing import MS_HOUR

FINAL_LAG_MS = 600_000
LOOP_S = 60
AGGREGATES = [
    ("events", "sum"),
    ("edits", "sum"),
    ("new_pages", "sum"),
    ("bot_events", "sum"),
    ("distinct_editors", "count_distinct"),
    ("bytes_delta", "sum"),
]
COLUMNS = [
    "event_id",
    "src_offset",
    "produced_at_ms",
    "wiki",
    "type",
    "bot",
    "editor_key",
    "length_old",
    "length_new",
]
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


def hourly_rows(table: pa.Table) -> list[dict]:
    order = pc.sort_indices(table, [("src_offset", "ascending"), ("produced_at_ms", "ascending")])
    ranked = pa.table(
        {"event_id": table["event_id"].take(order), "rank": pa.array(range(len(order)), pa.int64())}
    )
    first = ranked.group_by("event_id", use_threads=False).aggregate([("rank", "min")])
    kept = table.take(order.take(first["rank_min"]))
    counted = pa.table(
        {
            "wiki": kept["wiki"],
            "events": pa.repeat(1, kept.num_rows),
            "edits": _flag(pc.equal(kept["type"], "edit")),
            "new_pages": _flag(pc.equal(kept["type"], "new")),
            "bot_events": _flag(kept["bot"]),
            "distinct_editors": kept["editor_key"],
            "bytes_delta": pc.subtract(
                pc.fill_null(kept["length_new"], 0), pc.fill_null(kept["length_old"], 0)
            ),
        }
    )
    per_wiki = counted.group_by("wiki").aggregate(AGGREGATES)
    names = {f"{measure}_{how}": measure for measure, how in AGGREGATES}
    return per_wiki.rename_columns(names).sort_by("wiki").to_pylist()


def _flag(mask) -> pa.ChunkedArray:
    return pc.fill_null(mask, False).cast(pa.int64())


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
        rows = hourly_rows(
            pa.concat_tables(pq.read_table(p, columns=COLUMNS, use_threads=False) for p in paths)
        )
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
                conn.execute("select pg_advisory_lock(hashtext('hourly'))")
                n = run_once(conn, root, hours)
            print(f"hourly: rebuilt {n} hours")
        except psycopg.OperationalError as e:
            print(f"hourly: transient {type(e).__name__}: {e}")
            if args.once or args.rebuild:
                return 3
        if args.once or args.rebuild:
            return 0
        time.sleep(LOOP_S)

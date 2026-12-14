import argparse
import os
from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import psycopg
import pyarrow.parquet as pq

from wikistream.hourly import manifest_state

COLUMNS = {
    "wiki",
    "events",
    "edits",
    "new_pages",
    "bot_events",
    "distinct_editors",
    "bytes_delta",
}
UPSERT = (
    "insert into mart.wiki_daily as t (wiki, day, events, edits, new_pages, bot_events,"
    " distinct_editors, bytes_delta, max_file_id)"
    " values (%(wiki)s, %(day)s, %(events)s, %(edits)s, %(new_pages)s, %(bot_events)s,"
    " %(distinct_editors)s, %(bytes_delta)s, %(max_file_id)s)"
    " on conflict (wiki, day) do update set events = excluded.events, edits = excluded.edits,"
    " new_pages = excluded.new_pages, bot_events = excluded.bot_events,"
    " distinct_editors = excluded.distinct_editors, bytes_delta = excluded.bytes_delta,"
    " max_file_id = excluded.max_file_id,"
    " revision = t.revision + case when (t.events, t.edits, t.new_pages, t.bot_events,"
    " t.distinct_editors, t.bytes_delta) is distinct from (excluded.events, excluded.edits,"
    " excluded.new_pages, excluded.bot_events, excluded.distinct_editors, excluded.bytes_delta)"
    " then 1 else 0 end"
    " where (t.events, t.edits, t.new_pages, t.bot_events, t.distinct_editors, t.bytes_delta,"
    " t.max_file_id) is distinct from (excluded.events, excluded.edits, excluded.new_pages,"
    " excluded.bot_events, excluded.distinct_editors, excluded.bytes_delta, excluded.max_file_id)"
)
ABSENT = "delete from mart.wiki_daily where day = %s and wiki <> all(%s::text[])"


def day_start(day: date) -> datetime:
    return datetime.combine(day, time(), UTC)


def day_closed(day: date, watermark_ms: int) -> bool:
    return watermark_ms >= int((day_start(day) + timedelta(days=2, hours=1)).timestamp()) * 1000


def inputs_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream daily-inputs")
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)
    with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
        _, watermark = manifest_state(conn)
        if not day_closed(args.day, watermark):
            print(f"daily-inputs: {args.day} is not closed (event watermark {watermark} ms)")
            return 2
        files = conn.execute(
            "select file_id, path from ops.landing_file where event_hour >= %s and event_hour < %s"
            " order by file_id",
            (day_start(args.day), day_start(args.day) + timedelta(days=1)),
        ).fetchall()
    if not files:
        print(f"daily-inputs: no landing files for {args.day}")
        return 2
    args.out.parent.mkdir(parents=True, exist_ok=True)
    root = Path(os.environ["LANDING_DIR"])
    args.out.write_text("".join(f"{root / path}\n" for _, path in files))
    max_file_id = max(file_id for file_id, _ in files)
    Path(f"{args.out}.max_file_id").write_text(f"{max_file_id}\n")
    print(f"daily-inputs: {len(files)} files, max_file_id={max_file_id}")
    return 0


def load_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream load-daily")
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--max-file-id", required=True, type=int)
    args = parser.parse_args(argv)
    parts = sorted(args.input.glob("*.parquet"))
    if not parts or not (args.input / "_SUCCESS").exists():
        print(f"load-daily: {args.input} has no parquet files or no _SUCCESS marker")
        return 2
    rows = pq.read_table(parts, partitioning=None).to_pylist()
    if not rows:
        print(f"load-daily: {args.input} holds no rows")
        return 2
    if set(rows[0]) != COLUMNS:
        print(f"load-daily: columns {sorted(rows[0])} are not {sorted(COLUMNS)}")
        return 2
    with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
        (stored,) = conn.execute(
            "select max(max_file_id) from mart.wiki_daily where day = %s", (args.day,)
        ).fetchone()
        if stored is not None and args.max_file_id < stored:
            print(f"load-daily: max_file_id {args.max_file_id} is below stored {stored}")
            return 2
        with conn.transaction():
            conn.cursor().executemany(
                UPSERT, [{**r, "day": args.day, "max_file_id": args.max_file_id} for r in rows]
            )
            conn.execute(ABSENT, (args.day, [r["wiki"] for r in rows]))
    print(f"load-daily: {args.day} {len(rows)} wikis at max_file_id {args.max_file_id}")
    return 0

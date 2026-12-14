import json
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import psycopg

from wikistream import landing, wire
from wikistream.rmq import BrokerUnavailable, Delivery, Stream
from wikistream.schemas import RegistryUnavailable, SchemaCache, load_contract

CONSUMER = "lander"
CONTRACT = "wiki-recentchange"
FLUSH_S, FLUSH_MAX = 60, 50_000
IDLE_S = 0.01
MANIFEST_LOCK = "select pg_advisory_xact_lock_shared(hashtext('ops.landing_file'))"
FENCED = 4
CONTRACT_DIRS = {"rc.clean": "v1", "rc.v2.clean": "v2"}


@dataclass(frozen=True, slots=True)
class Context:
    stream: str
    cache: object
    reader: wire.ParsedSchema
    root: Path
    salt: bytes
    flush_s: float = FLUSH_S
    flush_max: int = FLUSH_MAX


@dataclass(frozen=True, slots=True)
class Flush:
    first: int
    last: int
    n_in: int
    major: int
    files: list[landing.LandedFile]
    rows: list[dict]
    max_produced: int


def check_salt(value: str | None) -> bytes:
    if value is None or len(value.encode()) < 16:
        raise ValueError("DCG_EDITOR_SALT must be at least 16 bytes")
    return value.encode()


def rows_of(batch: Sequence[Delivery], ctx: Context) -> list[dict]:
    rows = []
    for d in batch:
        _, record = wire.decode(d.body, ctx.cache, ctx.reader)
        rows.append(
            landing.to_landing_row(
                record,
                int(d.headers.get("major", 1)),
                int(d.headers["src_offset"]),
                int(d.headers["produced_at_ms"]),
                ctx.salt,
            )
        )
    return rows


def lock(conn, stream: str) -> bool:
    return conn.execute(
        "select pg_try_advisory_lock(hashtext(%s), hashtext(%s))", (CONSUMER, stream)
    ).fetchone()[0]


def _next_offset(conn, stream: str) -> int:
    return conn.execute(
        "select coalesce(max(last_offset), -1) + 1 from ops.stream_commit"
        " where consumer_id = %s and stream = %s",
        (CONSUMER, stream),
    ).fetchone()[0]


def commit(conn, ctx: Context, flush: Flush) -> bool:
    with conn.transaction():
        cur = conn.execute(
            "insert into ops.stream_commit"
            " (consumer_id, stream, first_offset, last_offset, n_in, n_out, n_dlq)"
            " select %(c)s, %(s)s, %(first)s, %(last)s, %(n_in)s, %(n_out)s, 0"
            " where %(first)s > (select coalesce(max(last_offset), -1)"
            "   from ops.stream_commit where consumer_id = %(c)s and stream = %(s)s)"
            " on conflict do nothing",
            {
                "c": CONSUMER,
                "s": ctx.stream,
                "first": flush.first,
                "last": flush.last,
                "n_in": flush.n_in,
                "n_out": len(flush.rows),
            },
        )
        if cur.rowcount == 0:
            return False
        conn.execute(MANIFEST_LOCK)
        conn.cursor().executemany(
            "insert into ops.landing_file (stream, first_offset, last_offset, event_hour, path,"
            " rows, max_event_ms, max_produced_at_ms) values (%s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    ctx.stream,
                    f.first,
                    f.last,
                    f.event_hour,
                    f.path.relative_to(ctx.root).as_posix(),
                    f.rows,
                    f.max_event_ms,
                    f.max_produced_at_ms,
                )
                for f in flush.files
            ],
        )
        labels = json.dumps({"consumer": CONSUMER, "stream": ctx.stream})
        null_users = sum(r["editor_key"] is None for r in flush.rows)
        conn.cursor().executemany(
            "insert into ops.metric (at, name, labels, value) values (now(), %s, %s, %s)",
            [
                ("clean_rows", labels, len(flush.rows)),
                ("null_user_rows", labels, null_users),
                ("max_produced_at_ms", labels, flush.max_produced),
            ],
        )
        conn.execute(
            "insert into ops.consumer_version (consumer_id, contract, major, last_seen_at)"
            " values (%s, %s, %s, now()) on conflict (consumer_id, contract, major)"
            " do update set last_seen_at = excluded.last_seen_at",
            (CONSUMER, CONTRACT, flush.major),
        )
    return True


def _flush(conn, ctx: Context, batch: list[Delivery]) -> bool:
    rows = rows_of(batch, ctx)
    first, last = batch[0].offset, batch[-1].offset
    files = landing.write_files(rows, ctx.root, ctx.stream, first, last)
    live = [int(d.headers["produced_at_ms"]) for d in batch if not d.headers.get("replay")]
    major = int(batch[0].headers.get("major", 1))
    flush = Flush(first, last, len(batch), major, files, rows, max(live, default=0))
    return commit(conn, ctx, flush)


def run(ctx: Context, stream, conn, stop_after: int | None = None) -> int:
    first = _next_offset(conn, ctx.stream)
    if stop_after is not None and first > stop_after:
        return 0
    batch: list[Delivery] = []
    started = time.monotonic()
    feed = stream.consume(ctx.stream, first, ctx.flush_max, IDLE_S)
    try:
        for d in feed:
            if d is not None:
                if not batch:
                    started = time.monotonic()
                batch.append(d)
            if not batch:
                continue
            reached = stop_after is not None and batch[-1].offset >= stop_after
            if not (
                reached or len(batch) >= ctx.flush_max or time.monotonic() - started >= ctx.flush_s
            ):
                continue
            if not _flush(conn, ctx, batch):
                return FENCED
            stream.ack(batch[-1].tag)
            batch = []
            if reached:
                return 0
    finally:
        feed.close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    try:
        salt = check_salt(os.environ.get("DCG_EDITOR_SALT"))
        name = os.environ["LANDER_STREAM"]
        dsn, url, root = os.environ["PG_DSN"], os.environ["RABBITMQ_URL"], os.environ["LANDING_DIR"]
        contract_dir = Path(os.environ["CONTRACTS_DIR"]) / "wiki.recentchange" / CONTRACT_DIRS[name]
        _, props = load_contract(contract_dir)
        reader = wire.parse(json.loads((contract_dir / "schema.avsc").read_text()))
        cache = SchemaCache(
            os.environ["REGISTRY_URL"],
            Path(os.environ["SCHEMA_CACHE_DIR"]),
            props["registrySubject"],
        )
    except (KeyError, ValueError, OSError) as e:
        print(f"land: config: {type(e).__name__}: {e}")
        return 2
    ctx = Context(name, cache, reader, Path(root), salt)
    with psycopg.connect(dsn, autocommit=True) as lock_conn:
        if not lock(lock_conn, name):
            print(f"land: {CONSUMER} on {name} already holds the advisory lock")
            return FENCED
        delay = 1
        while True:
            try:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    stream = Stream(url)
                    try:
                        return run(ctx, stream, conn)
                    finally:
                        stream.close()
            except (RegistryUnavailable, BrokerUnavailable, psycopg.OperationalError) as e:
                print(f"land: transient {type(e).__name__}: {e}; retry in {delay} s")
                time.sleep(delay)
                delay = min(delay * 2, 60)

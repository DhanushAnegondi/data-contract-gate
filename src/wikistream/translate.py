import argparse
import json
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

import psycopg

from wikistream import rules as rules_mod
from wikistream import wire
from wikistream.rmq import BrokerUnavailable, Delivery, Stream
from wikistream.rules import Rule
from wikistream.schemas import RegistryUnavailable, SchemaCache, UnknownSchemaId, load_contract
from wikistream.validator import (
    BATCH_MAX,
    BATCH_WAIT_S,
    COMMIT_MAX,
    COMMIT_S,
    FENCED,
    IDLE_S,
    PREFETCH,
    DeadLetter,
)

CONSUMER = "translator-v2"
CONSUMER_STAGE = "translator"
RULE_ID = "T01"


@dataclass(frozen=True, slots=True)
class Translated:
    clean: list[tuple[Delivery, bytes]]
    dead: list[DeadLetter]


def to_v2(record: dict) -> dict:
    out = {k: v for k, v in record.items() if k not in ("timestamp", "user")}
    return out | {"event_ts": record["timestamp"] * 1000, "editor": record["user"]}


def translate_batch(
    batch: Sequence[Delivery],
    cache: SchemaCache,
    reader: wire.ParsedSchema,
    v2_id: int,
    v2_schema: wire.ParsedSchema,
    rules: Sequence[Rule],
) -> Translated:
    decoded, dead = [], []
    for d in batch:
        try:
            _, record = wire.decode(d.body, cache, reader)
        except wire.WireError as e:
            dead.append(DeadLetter(d, RULE_ID, f"WireError {e}"[:500], -1))
        except (UnknownSchemaId, wire.DecodeError) as e:
            error = f"{type(e).__name__} {e}"[:500]
            dead.append(DeadLetter(d, RULE_ID, error, wire.split(d.body)[0]))
        else:
            decoded.append((d, to_v2(record)))
    fields = {r.id: r.field for r in rules}
    verdicts = rules_mod.evaluate(
        [row for _, row in decoded],
        [int(d.headers["produced_at_ms"]) for d, _ in decoded],
        rules,
    )
    clean = []
    for (d, row), rule_id in zip(decoded, verdicts, strict=True):
        if rule_id is None:
            clean.append((d, wire.encode(v2_id, v2_schema, row)))
        else:
            error = f"{rule_id} {fields[rule_id]}={row[fields[rule_id]]!r}"[:500]
            dead.append(DeadLetter(d, RULE_ID, error, wire.split(d.body)[0]))
    dead.sort(key=lambda x: x.delivery.offset)
    return Translated(clean, dead)


def v2_messages(
    clean: Sequence[tuple[Delivery, bytes]], src_stream: str
) -> list[tuple[bytes, dict]]:
    return [
        (body, {**d.headers, "major": 2, "translated_from": f"{src_stream}:{d.offset}"})
        for d, body in clean
    ]


def dlq_messages(
    dead: Sequence[DeadLetter], src_stream: str, now_ms: int
) -> list[tuple[bytes, dict]]:
    return [
        (
            x.delivery.body,
            {
                **x.delivery.headers,
                "dlq_key": f"{CONSUMER_STAGE}:{src_stream}:{x.delivery.offset}",
                "stage": CONSUMER_STAGE,
                "input_stream": src_stream,
                "input_offset": x.delivery.offset,
                "rule_id": x.rule_id,
                "error": x.error,
                "schema_id": x.schema_id,
                "failed_at_ms": now_ms,
                "translated_from": f"{src_stream}:{x.delivery.offset}",
            },
        )
        for x in dead
    ]


@dataclass
class Context:
    contract: str
    inp: str
    out: str
    dlq: str
    cache: SchemaCache
    reader: wire.ParsedSchema
    v2_id: int
    v2_schema: wire.ParsedSchema
    rules: list[Rule]


def context(from_dir: Path, to_dir: Path) -> Context:
    c1, p1 = load_contract(from_dir)
    c2, p2 = load_contract(to_dir)
    url, cache_dir = os.environ["REGISTRY_URL"], Path(os.environ["SCHEMA_CACHE_DIR"])
    v2_raw = json.loads((Path(to_dir) / p2["schemaFile"]).read_text())
    return Context(
        c1["id"],
        p1["streams"][1],
        p2["streams"][1],
        p2["streams"][2],
        SchemaCache(url, cache_dir, p1["registrySubject"]),
        wire.parse(json.loads((Path(from_dir) / p1["schemaFile"]).read_text())),
        SchemaCache(url, cache_dir, p2["registrySubject"]).id_for(v2_raw),
        wire.parse(v2_raw),
        rules_mod.load_rules(c2),
    )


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


@dataclass
class Window:
    first: int = -1
    last: int = -1
    n_out: int = 0
    dead: list[DeadLetter] = field(default_factory=list)


def commit(conn, ctx: Context, w: Window) -> bool:
    with conn.transaction():
        cur = conn.execute(
            "insert into ops.stream_commit"
            " (consumer_id, stream, first_offset, last_offset, n_in, n_out, n_dlq)"
            " select %(c)s, %(s)s, %(first)s, %(last)s, %(n_in)s, %(n_out)s, %(n_dlq)s"
            " where %(first)s > (select coalesce(max(last_offset), -1)"
            "   from ops.stream_commit where consumer_id = %(c)s and stream = %(s)s)"
            " on conflict do nothing",
            {
                "c": CONSUMER,
                "s": ctx.inp,
                "first": w.first,
                "last": w.last,
                "n_in": w.n_out + len(w.dead),
                "n_out": w.n_out,
                "n_dlq": len(w.dead),
            },
        )
        if cur.rowcount == 0:
            return False
        conn.cursor().executemany(
            "insert into ops.dlq_index (dlq_key, stage, input_stream, input_offset, src_offset,"
            " rule_id, schema_id, failed_at)"
            " values (%s, %s, %s, %s, %s, %s, %s, now())"
            " on conflict (dlq_key) do nothing",
            [
                (
                    f"{CONSUMER_STAGE}:{ctx.inp}:{x.delivery.offset}",
                    CONSUMER_STAGE,
                    ctx.inp,
                    x.delivery.offset,
                    x.delivery.headers.get("src_offset"),
                    x.rule_id,
                    x.schema_id,
                )
                for x in w.dead
            ],
        )
        conn.execute(
            "insert into ops.consumer_version (consumer_id, contract, major, last_seen_at)"
            " values (%s, %s, 1, now()) on conflict (consumer_id, contract, major)"
            " do update set last_seen_at = excluded.last_seen_at",
            (CONSUMER, ctx.contract),
        )
    return True


def run(ctx: Context, stream: Stream, conn, stop_after: int | None = None) -> int:
    w, batch = Window(), []
    batch_at = last_commit = time.monotonic()
    feed = stream.consume(ctx.inp, _next_offset(conn, ctx.inp), PREFETCH, IDLE_S)
    try:
        for d in feed:
            if d is not None:
                batch_at = batch_at if batch else time.monotonic()
                batch.append(d)
            if batch and (
                d is None or len(batch) >= BATCH_MAX or time.monotonic() - batch_at >= BATCH_WAIT_S
            ):
                result = translate_batch(
                    batch, ctx.cache, ctx.reader, ctx.v2_id, ctx.v2_schema, ctx.rules
                )
                now_ms = int(time.time() * 1000)
                stream.publish_batch(ctx.dlq, dlq_messages(result.dead, ctx.inp, now_ms))
                stream.publish_batch(ctx.out, v2_messages(result.clean, ctx.inp))
                stream.ack(batch[-1].tag)
                w.first = batch[0].offset if w.first < 0 else w.first
                w.last = batch[-1].offset
                w.n_out += len(result.clean)
                w.dead += result.dead
                batch = []
            done = stop_after is not None and w.last >= stop_after
            if w.last >= 0 and (
                done
                or w.n_out + len(w.dead) >= COMMIT_MAX
                or time.monotonic() - last_commit >= COMMIT_S
            ):
                if not commit(conn, ctx, w):
                    return FENCED
                if done:
                    return 0
                w, last_commit = Window(), time.monotonic()
    finally:
        feed.close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream translate")
    parser.add_argument("--from-contract", required=True, type=Path)
    parser.add_argument("--to-contract", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        ctx = context(args.from_contract, args.to_contract)
        dsn, url = os.environ["PG_DSN"], os.environ["RABBITMQ_URL"]
    except (KeyError, OSError, ValueError, UnknownSchemaId) as e:
        print(f"translate: config: {e}")
        return 2
    except RegistryUnavailable as e:
        print(f"translate: registry: {e}")
        return 3
    with psycopg.connect(dsn, autocommit=True) as lock_conn:
        if not lock(lock_conn, ctx.inp):
            print(f"translate: {CONSUMER} on {ctx.inp} already holds the advisory lock")
            return FENCED
        delay = 1
        while True:
            try:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    stream = Stream(url)
                    try:
                        code = run(ctx, stream, conn)
                    finally:
                        stream.close()
            except (RegistryUnavailable, BrokerUnavailable, psycopg.OperationalError) as e:
                print(f"translate: transient {type(e).__name__}: {e}; retry in {delay} s")
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            if code == FENCED:
                print(f"translate: fenced on {ctx.inp}")
            return code

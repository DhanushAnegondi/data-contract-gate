import argparse
import json
import os
import time
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

import psycopg

from obskit import Alert, alert, notify
from wikistream import ledger, wire
from wikistream import rules as rules_mod
from wikistream.rmq import BrokerUnavailable, Delivery, PublishNotConfirmed, Stream
from wikistream.rules import Rule
from wikistream.schemas import RegistryUnavailable, SchemaCache, UnknownSchemaId, load_contract

CONSUMER = "validator"
BATCH_MAX, BATCH_WAIT_S, IDLE_S, PREFETCH = 1000, 0.01, 0.01, 2000
COMMIT_S, COMMIT_MAX = 1.0, 10_000
WINDOW_S, MIN_RECORDS, HALT_POLL_S = 300, 500, 30
FENCED, HALTED = 4, 5


@dataclass(frozen=True, slots=True)
class DeadLetter:
    delivery: Delivery
    rule_id: str
    error: str
    schema_id: int


@dataclass(frozen=True, slots=True)
class BatchResult:
    clean: list[Delivery]
    dead: list[DeadLetter]
    null_user_rows: int = 0


def validate_batch(
    batch: Sequence[Delivery], cache: SchemaCache, reader: wire.ParsedSchema, rules: Sequence[Rule]
) -> BatchResult:
    decoded, dead = [], []
    for d in batch:
        try:
            schema_id, record = wire.decode(d.body, cache, reader)
        except wire.WireError as e:
            dead.append(DeadLetter(d, "D01", str(e), -1))
        except UnknownSchemaId as e:
            dead.append(DeadLetter(d, "D02", str(e), wire.split(d.body)[0]))
        except wire.DecodeError as e:
            dead.append(DeadLetter(d, "D03", str(e), wire.split(d.body)[0]))
        else:
            produced = d.headers.get("produced_at_ms")
            if isinstance(produced, int) and not isinstance(produced, bool):
                decoded.append((d, schema_id, record))
            else:
                dead.append(
                    DeadLetter(d, "D04", "produced_at_ms header missing or not an int", schema_id)
                )
    by_id = {r.id: r for r in rules}
    verdicts = rules_mod.evaluate(
        [rec for _, _, rec in decoded],
        [int(d.headers["produced_at_ms"]) for d, _, _ in decoded],
        rules,
    )
    clean, null_user = [], 0
    for (d, schema_id, record), rule_id in zip(decoded, verdicts, strict=True):
        if rule_id is None:
            clean.append(d)
            null_user += record.get("user") is None
        else:
            f = by_id[rule_id].field
            dead.append(DeadLetter(d, rule_id, f"{rule_id} {f}={record[f]!r}"[:500], schema_id))
    dead.sort(key=lambda x: x.delivery.offset)
    return BatchResult(clean, dead, null_user)


def counted(result: BatchResult, suppress_until: int) -> tuple[int, int]:
    n_dlq = sum(x.delivery.offset > suppress_until for x in result.dead)
    return sum(d.offset > suppress_until for d in result.clean) + n_dlq, n_dlq


class Breaker:
    def __init__(self, max_rate: float, window_s: int, min_records: int) -> None:
        self.max_rate, self.window_s, self.min_records = max_rate, window_s, min_records
        self._window: deque[tuple[float, int, int]] = deque()
        self.n_in = self.n_dlq = 0

    def add(self, now_s: float, n_in: int, n_dlq: int) -> bool:
        self._window.append((now_s, n_in, n_dlq))
        self.n_in += n_in
        self.n_dlq += n_dlq
        while self._window[0][0] <= now_s - self.window_s:
            _, old_in, old_dlq = self._window.popleft()
            self.n_in -= old_in
            self.n_dlq -= old_dlq
        return self.n_in >= self.min_records and self.n_dlq > self.max_rate * self.n_in


@dataclass
class Context:
    contract: str
    owner: str
    raw: str
    clean: str
    dlq: str
    cache: SchemaCache
    reader: wire.ParsedSchema
    rules: list[Rule]
    max_rate: float
    sha: str


def context(contract_dir: Path) -> Context:
    contract, props = load_contract(contract_dir)
    raw, clean, dlq = props["streams"]
    sla = {s["property"]: s["value"] for s in contract["slaProperties"]}
    team = {p["property"]: p["value"] for p in contract["team"]["customProperties"]}
    return Context(
        contract["id"],
        team["oncall"],
        raw,
        clean,
        dlq,
        SchemaCache(
            os.environ["REGISTRY_URL"],
            Path(os.environ["SCHEMA_CACHE_DIR"]),
            props["registrySubject"],
        ),
        wire.parse(json.loads((Path(contract_dir) / props["schemaFile"]).read_text())),
        rules_mod.load_rules(contract),
        sla["maxViolationRate"] / 100,
        os.environ.get("GIT_SHA", "dev"),
    )


@dataclass
class Pending:
    first: int = -1
    last: int = -1
    n_in: int = 0
    n_out: int = 0
    dead: list[DeadLetter] = field(default_factory=list)
    null_user: int = 0
    max_produced: int = 0


def _commit(conn, ctx: Context, p: Pending, halt: tuple[int, int] | None) -> bool:
    try:
        with conn.transaction():
            if not ledger.insert_commit(
                conn,
                CONSUMER,
                ctx.raw,
                p.first,
                p.last,
                n_in=p.n_in,
                n_out=p.n_out,
                n_dlq=len(p.dead),
            ):
                raise _Fenced
            conn.cursor().executemany(
                "insert into ops.dlq_index (dlq_key, stage, input_stream, input_offset, src_offset,"
                " rule_id, schema_id, failed_at)"
                " values (%s, 'validator', %s, %s, %s, %s, %s, now())"
                " on conflict (dlq_key) do nothing",
                [
                    (
                        f"validator:{ctx.raw}:{x.delivery.offset}",
                        ctx.raw,
                        x.delivery.offset,
                        x.delivery.offset,
                        x.rule_id,
                        x.schema_id,
                    )
                    for x in p.dead
                ],
            )
            labels = json.dumps({"consumer": CONSUMER, "stream": ctx.raw})
            conn.cursor().executemany(
                "insert into ops.metric (at, name, labels, value) values (now(), %s, %s, %s)",
                [
                    ("clean_rows", labels, p.n_out),
                    ("null_user_rows", labels, p.null_user),
                    ("max_produced_at_ms", labels, p.max_produced),
                ],
            )
            ledger.heartbeat(conn, CONSUMER, ctx.contract, 1)
            if halt is not None:
                _open_halt(conn, ctx, p.last, *halt)
    except _Fenced:
        return False
    return True


class _Fenced(Exception): ...


def _page(ctx: Context, halt_id: int, reason: str) -> Alert:
    return Alert(
        "maxViolationRate",
        ctx.contract,
        "page",
        ctx.owner,
        reason,
        f"halt:{ctx.contract}:{halt_id}",
    )


def _open_halt(conn, ctx: Context, at_offset: int, window_in: int, window_dlq: int) -> None:
    reason = f"breaker: {window_dlq} of {window_in} dead-lettered in {WINDOW_S} s"
    row = conn.execute(
        "insert into ops.halt (contract, opened_at, reason, window_in, window_dlq, at_offset)"
        " values (%s, now(), %s, %s, %s, %s)"
        " on conflict (contract) where closed_at is null do nothing returning halt_id",
        (ctx.contract, reason, window_in, window_dlq, at_offset),
    ).fetchone()
    if row is not None:
        alert(conn, _page(ctx, row[0], reason))


def _halted(conn, contract: str) -> tuple[int, str] | None:
    return conn.execute(
        "select halt_id, reason from ops.halt where contract = %s and closed_at is null",
        (contract,),
    ).fetchone()


def _suppress_until(conn, contract: str) -> int:
    row = conn.execute(
        "select suppress_until_offset from ops.halt where contract = %s"
        " and closed_at is not null order by halt_id desc limit 1",
        (contract,),
    ).fetchone()
    return row[0] if row and row[0] is not None else -1


def _publish(stream: Stream, ctx: Context, result: BatchResult) -> None:
    now_ms = int(time.time() * 1000)
    root = {"src_stream": ctx.raw, "validator": ctx.sha}
    stream.publish_batch(
        ctx.dlq,
        [
            (
                x.delivery.body,
                {
                    **x.delivery.headers,
                    **root,
                    "src_offset": x.delivery.offset,
                    "dlq_key": f"validator:{ctx.raw}:{x.delivery.offset}",
                    "stage": "validator",
                    "input_stream": ctx.raw,
                    "input_offset": x.delivery.offset,
                    "rule_id": x.rule_id,
                    "error": x.error,
                    "schema_id": x.schema_id,
                    "failed_at_ms": now_ms,
                },
            )
            for x in result.dead
        ],
    )
    stream.publish_batch(
        ctx.clean,
        [
            (d.body, {**d.headers, **root, "src_offset": d.offset, "replay": 0})
            for d in result.clean
        ],
    )


def run(ctx: Context, stream: Stream, conn, stop_after: int | None = None) -> int:
    if _halted(conn, ctx.contract):
        return HALTED
    suppress = _suppress_until(conn, ctx.contract)
    breaker = Breaker(ctx.max_rate, WINDOW_S, MIN_RECORDS)
    pending = Pending()
    batch: list[Delivery] = []
    batch_at = last_commit = time.monotonic()
    feed = stream.consume(ctx.raw, ledger.next_offset(conn, CONSUMER, ctx.raw), PREFETCH, IDLE_S)
    try:
        for d in feed:
            if d is not None:
                batch_at = batch_at if batch else time.monotonic()
                batch.append(d)
            if batch and (
                d is None or len(batch) >= BATCH_MAX or time.monotonic() - batch_at >= BATCH_WAIT_S
            ):
                result = validate_batch(batch, ctx.cache, ctx.reader, ctx.rules)
                _publish(stream, ctx, result)
                stream.ack(batch[-1].tag)
                pending.first = batch[0].offset if pending.n_in == 0 else pending.first
                pending.n_in += len(batch)
                pending.last = batch[-1].offset
                pending.n_out += len(result.clean)
                pending.dead += result.dead
                pending.null_user += result.null_user_rows
                pending.max_produced = max(
                    [pending.max_produced]
                    + [
                        x.headers["produced_at_ms"]
                        for x in result.clean
                        if not x.headers.get("replay")
                    ]
                )
                batch = []
                if breaker.add(time.monotonic(), *counted(result, suppress)):
                    halt = (breaker.n_in, breaker.n_dlq)
                    return HALTED if _commit(conn, ctx, pending, halt) else FENCED
            done = stop_after is not None and pending.last >= stop_after
            if pending.n_in and (
                done or pending.n_in >= COMMIT_MAX or time.monotonic() - last_commit >= COMMIT_S
            ):
                if not _commit(conn, ctx, pending, None):
                    return FENCED
                if done:
                    return 0
                pending, last_commit = Pending(), time.monotonic()
    finally:
        feed.close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream validate")
    parser.add_argument("--contract", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        ctx = context(args.contract)
        dsn, url = os.environ["PG_DSN"], os.environ["RABBITMQ_URL"]
    except (KeyError, OSError, ValueError) as e:
        print(f"validate: config: {e}")
        return 2
    lock_conn, delay = None, 1
    try:
        while True:
            try:
                lock_conn = ledger.lock(dsn, CONSUMER, ctx.raw, lock_conn)
                if lock_conn is None:
                    print(f"validate: {CONSUMER} on {ctx.raw} already holds the advisory lock")
                    return FENCED
                with psycopg.connect(dsn, autocommit=True) as conn:
                    # Halted: page again without touching the broker, which may be down too.
                    code = HALTED if _halted(conn, ctx.contract) else None
                    if code is None:
                        stream = Stream(url)
                        try:
                            missing = [s for s in (ctx.clean, ctx.dlq) if not stream.exists(s)]
                            if missing:
                                print(f"validate: output streams missing: {missing}")
                                return 2
                            code = run(ctx, stream, conn)
                        finally:
                            stream.close()
                    hook = os.environ.get("ALERT_WEBHOOK_URL")
                    if code == HALTED and hook and (halt := _halted(conn, ctx.contract)):
                        notify(hook, _page(ctx, *halt))
            except (
                RegistryUnavailable,
                BrokerUnavailable,
                PublishNotConfirmed,
                psycopg.OperationalError,
            ) as e:
                print(f"validate: transient {type(e).__name__}: {e}; retry in {delay} s")
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            delay = 1
            if code == FENCED:
                print(f"validate: fenced on {ctx.raw}")
                return FENCED
            if code == HALTED:
                time.sleep(HALT_POLL_S)
    finally:
        if lock_conn is not None:
            lock_conn.close()

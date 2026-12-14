import argparse
import os
from collections.abc import Iterable, Sequence
from pathlib import Path

import psycopg

from wikistream import validator, wire
from wikistream.rmq import BrokerUnavailable, Delivery, PublishNotConfirmed, Stream
from wikistream.schemas import RegistryUnavailable

FIXES = {
    "ts_ms_to_s": lambda r: (
        r | {"timestamp": r["timestamp"] // 1000} if r["timestamp"] >= 100_000_000_000 else r
    ),
}
KEEP = ("event_id", "produced_at_ms", "contract", "major")


def select(dlq: Iterable[Delivery], untriaged: set[str], limit: int) -> list[Delivery]:
    picked: dict[str, Delivery] = {}
    for d in dlq:
        key = d.headers.get("dlq_key")
        if len(picked) >= limit:
            break
        if key in untriaged and key not in picked:
            picked[key] = d
    return list(picked.values())


def _refix(d: Delivery, ctx: validator.Context, fix: str | None) -> Delivery:
    try:
        schema_id = wire.split(d.body)[0]
        writer = ctx.cache.by_id(schema_id)
        _, record = wire.decode(d.body, ctx.cache, writer)
    except (wire.WireError, wire.DecodeError, LookupError):
        return d
    record = FIXES[fix](record) if fix else record
    headers = {"event_id": record["event_id"]} | d.headers
    return Delivery(d.offset, wire.encode(schema_id, writer, record), headers, d.tag)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream replay")
    parser.add_argument("--contract", required=True, type=Path)
    parser.add_argument("--rule", required=True)
    parser.add_argument("--fix", choices=sorted(FIXES))
    parser.add_argument("--limit", type=int, default=10_000)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--discard", action="store_true")
    parser.add_argument("--note")
    args = parser.parse_args(argv)
    if args.discard and not args.note:
        parser.error("--discard needs --note")
    if args.rule[0] not in "RD" and not args.discard:
        print(f"replay: {args.rule} replays through the producer or translator, not built in M1.3")
        return 3
    try:
        return _run(args)
    except (RegistryUnavailable, BrokerUnavailable, PublishNotConfirmed, psycopg.Error) as e:
        print(f"replay: infrastructure {type(e).__name__}: {e}")
        return 3


def _run(args: argparse.Namespace) -> int:
    ctx = validator.context(args.contract)
    stream = Stream(os.environ["RABBITMQ_URL"])
    try:
        with psycopg.connect(os.environ["PG_DSN"], autocommit=True) as conn:
            if args.discard:
                rows = conn.execute(
                    "select dlq_key from ops.dlq_index where rule_id = %s and triage is null"
                    " and (stage <> 'validator' or input_stream = %s)"
                    " order by failed_at, dlq_key limit %s",
                    (args.rule, ctx.raw, args.limit),
                )
                done, still = [r[0] for r in rows], []
            else:
                untriaged = {
                    r[0]
                    for r in conn.execute(
                        "select dlq_key from ops.dlq_index where stage = 'validator'"
                        " and input_stream = %s and rule_id = %s and triage is null",
                        (ctx.raw, args.rule),
                    )
                }
                picked = select(
                    stream.read_range(ctx.dlq, 0, stream.tail_offset(ctx.dlq)),
                    untriaged,
                    args.limit,
                )
                result = validator.validate_batch(
                    [_refix(d, ctx, args.fix) for d in picked], ctx.cache, ctx.reader, ctx.rules
                )
                done = [d.headers["dlq_key"] for d in result.clean]
                still = [x.delivery.headers["dlq_key"] for x in result.dead]
                if not args.dry_run:
                    stream.publish_batch(
                        ctx.clean,
                        [
                            (
                                d.body,
                                {
                                    **{k: d.headers[k] for k in KEEP if k in d.headers},
                                    "src_stream": ctx.raw,
                                    "src_offset": d.headers["src_offset"],
                                    "validator": ctx.sha,
                                    "replay": 1,
                                    "fix": args.fix or "",
                                },
                            )
                            for d in result.clean
                        ],
                    )
            if not args.dry_run and done:
                conn.execute(
                    "update ops.dlq_index set triage = %s, fix = %s, note = %s, triaged_at = now()"
                    " where dlq_key = any(%s) and triage is null",
                    ("discarded" if args.discard else "replayed", args.fix, args.note, done),
                )
    finally:
        stream.close()
    verb = "discarded" if args.discard else "published"
    print(
        f"replay {args.rule}: {verb} {len(done)}, still failing {len(still)} {still[:20]}"
        + (" (dry run)" if args.dry_run else "")
    )
    return 0

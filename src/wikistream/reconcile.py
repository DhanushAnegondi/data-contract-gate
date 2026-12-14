import argparse
import os
from collections.abc import Sequence

import psycopg

from wikistream.rmq import Stream
from wikistream.schemas import load_contract, v1_dir


def check(
    a: int, b: int, clean: set[int], dlq: set[int], commits: Sequence[tuple[int, int]]
) -> tuple[list[int], list[int], list[tuple[int, int]]]:
    missing = sorted(set(range(a, b)) - clean - dlq)
    gaps, expected = [], a
    for first, last in sorted(commits):
        first, last = max(first, a), min(last, b - 1)
        if first > last:
            continue
        if first > expected:
            gaps.append((expected, first - 1))
        expected = max(expected, last + 1)
    if expected < b:
        gaps.append((expected, b - 1))
    return missing, sorted(clean & dlq), gaps


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream reconcile")
    parser.add_argument("--from", dest="a", type=int, required=True)
    parser.add_argument("--to", dest="b", type=int, required=True)
    args = parser.parse_args(argv)
    a, b = args.a, args.b
    raw, clean_stream, _ = load_contract(v1_dir())[1]["streams"]
    stream = Stream(os.environ["RABBITMQ_URL"])
    try:
        clean = {
            int(d.headers["src_offset"])
            for d in stream.read_range(clean_stream, 0, stream.tail_offset(clean_stream))
            if d.headers.get("replay") == 0 and a <= int(d.headers["src_offset"]) < b
        }
    finally:
        stream.close()
    with psycopg.connect(os.environ["PG_DSN"]) as conn:
        dlq = {
            r[0]
            for r in conn.execute(
                "select src_offset from ops.dlq_index where stage = 'validator'"
                " and input_stream = %s and src_offset >= %s and src_offset < %s",
                (raw, a, b),
            )
        }
        commits = conn.execute(
            "select first_offset, last_offset from ops.stream_commit"
            " where consumer_id = 'validator' and stream = %s"
            " and last_offset >= %s and first_offset < %s",
            (raw, a, b),
        ).fetchall()
    missing, both, gaps = check(a, b, clean, dlq, commits)
    print(
        f"reconcile [{a}, {b}): clean {len(clean)}, dlq {len(dlq)}, missing {len(missing)}"
        f" {missing[:10]}, both {len(both)} {both[:10]}, ledger gaps {gaps[:10]}"
    )
    return 0 if not (missing or both or gaps) else 1

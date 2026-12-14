import argparse
import os
from collections.abc import Sequence

import psycopg

from wikistream.rmq import Stream
from wikistream.schemas import load_contract, v1_dir

MARGIN_S = 60


def check(
    a: int,
    b: int,
    read: set[int],
    clean: set[int],
    dlq: set[int],
    commits: Sequence[tuple[int, int, int]],
) -> tuple[list[int], list[int], list[int], list[int], int]:
    rows = sorted(commits)
    uncovered, i = [], 0
    for o in sorted(read):
        while i < len(rows) and rows[i][1] < o:
            i += 1
        if i == len(rows) or rows[i][0] > o:
            uncovered.append(o)
    counted = sum(
        n if a <= first and last < b else sum(max(first, a) <= o <= min(last, b - 1) for o in read)
        for first, last, n in rows
    )
    return (
        sorted(read - clean - dlq),
        sorted(clean & dlq),
        sorted((clean | dlq) - read),
        uncovered,
        counted,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream reconcile")
    parser.add_argument("--from", dest="a", type=int, required=True)
    parser.add_argument("--to", dest="b", type=int, required=True)
    args = parser.parse_args(argv)
    a, b = args.a, args.b
    raw, clean_stream, _ = load_contract(v1_dir())[1]["streams"]
    with psycopg.connect(os.environ["PG_DSN"]) as conn:
        conn.isolation_level, conn.read_only = psycopg.IsolationLevel.REPEATABLE_READ, True
        dlq = {
            r[0]
            for r in conn.execute(
                "select src_offset from ops.dlq_index where stage = 'validator'"
                " and input_stream = %s and src_offset >= %s and src_offset < %s",
                (raw, a, b),
            )
        }
        commits = conn.execute(
            "select first_offset, last_offset, n_in from ops.stream_commit"
            " where consumer_id = 'validator' and stream = %s"
            " and last_offset >= %s and first_offset < %s",
            (raw, a, b),
        ).fetchall()
        since = conn.execute(
            "select extract(epoch from max(committed_at)) from ops.stream_commit"
            " where consumer_id = 'validator' and stream = %s and last_offset < %s",
            (raw, a),
        ).fetchone()[0]
    stream = Stream(os.environ["RABBITMQ_URL"])
    try:
        read = {d.offset for d in stream.read_range(raw, a, b)}
        start = 0 if since is None else stream.offset_at(clean_stream, float(since) - MARGIN_S)
        clean = {
            int(d.headers["src_offset"])
            for d in stream.read_range(clean_stream, start, stream.tail_offset(clean_stream))
            if d.headers.get("replay") == 0 and a <= int(d.headers["src_offset"]) < b
        }
    finally:
        stream.close()
    missing, both, extra, uncovered, counted = check(a, b, read, clean, dlq, commits)
    rows = sorted(commits)
    pairs = zip(rows, rows[1:], strict=False)
    overlap = [(p[0], p[1], q[0], q[1]) for p, q in pairs if q[0] <= p[1]]
    print(
        f"reconcile [{a}, {b}): read {len(read)}, clean {len(clean)}, dlq {len(dlq)},"
        f" missing {missing[:10]}, both {both[:10]}, extra {extra[:10]},"
        f" uncovered {uncovered[:10]}, overlap {overlap[:10]}, ledger n_in {counted}"
    )
    clean_run = not (missing or both or extra or uncovered or overlap)
    return 0 if clean_run and counted == len(read) else 1

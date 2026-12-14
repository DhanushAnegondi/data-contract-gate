import argparse
import os
from collections.abc import Sequence

import psycopg

from wikistream.rmq import Stream
from wikistream.schemas import load_contract, v1_dir


def resume_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream resume")
    parser.add_argument("--contract", required=True)
    parser.add_argument("--suppress-until", required=True)
    parser.add_argument("--note", required=True)
    args = parser.parse_args(argv)
    if args.suppress_until == "tail":
        raw = load_contract(v1_dir())[1]["streams"][0]
        stream = Stream(os.environ["RABBITMQ_URL"])
        try:
            until = stream.tail_offset(raw) - 1
        finally:
            stream.close()
    else:
        until = int(args.suppress_until)
    with psycopg.connect(os.environ["PG_DSN"]) as conn:
        closed = conn.execute(
            "update ops.halt set closed_at = now(), note = %s, suppress_until_offset = %s"
            " where contract = %s and closed_at is null",
            (args.note, until, args.contract),
        ).rowcount
    if not closed:
        print(f"resume: no open halt for {args.contract}")
        return 1
    print(
        f"resume: closed the halt on {args.contract}; offsets <= {until} stay outside the breaker"
    )
    return 0

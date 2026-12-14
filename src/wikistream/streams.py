import argparse
import os
from collections.abc import Sequence

from pika.exceptions import ChannelClosedByBroker

from wikistream.rmq import Stream

GB = 10**9
STREAMS = {
    "rc.raw": ("7D", 10 * GB),
    "rc.clean": ("7D", 10 * GB),
    "rc.dlq": ("14D", 2 * GB),
    "rc.v2.clean": ("7D", 10 * GB),
}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wikistream streams")
    parser.add_argument("--prefix", default="")
    args = parser.parse_args(argv)
    stream = Stream(os.environ["RABBITMQ_URL"])
    try:
        for name, (max_age, max_bytes) in STREAMS.items():
            try:
                stream.declare(args.prefix + name, max_age, max_bytes)
            except ChannelClosedByBroker as e:
                if e.reply_code != 406:
                    raise
                print(f"streams: {args.prefix + name} exists with other retention: {e.reply_text}")
                return 3
            print(f"streams: {args.prefix + name} max-age {max_age} max-bytes {max_bytes}")
    finally:
        stream.close()
    return 0

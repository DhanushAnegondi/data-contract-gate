"""Latency from the producer header produced_at_ms to the validator commit that covered each record.

PG_DSN=... RABBITMQ_URL=... uv run python scripts/latency.py <since ISO> <until ISO>
"""

import bisect
import os
import sys
from datetime import datetime

import psycopg

from wikistream.rmq import Stream

since = datetime.fromisoformat(sys.argv[1])
until = datetime.fromisoformat(sys.argv[2])
with psycopg.connect(os.environ["PG_DSN"]) as conn:
    commits = conn.execute(
        "select first_offset, last_offset, committed_at from ops.stream_commit"
        " where consumer_id = 'validator' and committed_at between %s and %s order by first_offset",
        [since, until],
    ).fetchall()
starts = [c[0] for c in commits]
lo, hi = commits[0][0], commits[-1][1]
stream = Stream(os.environ["RABBITMQ_URL"])
lat = []
for d in stream.read_range("rc.raw", lo, hi + 1):
    i = bisect.bisect_right(starts, d.offset) - 1
    first, last, at = commits[i]
    if first <= d.offset <= last:
        lat.append(at.timestamp() * 1000 - d.headers["produced_at_ms"])
stream.close()
lat.sort()


def pct(p):
    return lat[min(len(lat) - 1, int(p / 100 * len(lat)))]


print(f"validator commits {len(commits)} between {since} and {until}, rc.raw offsets {lo}..{hi}")
print(f"records matched {len(lat)}")
print(
    "produced_at_ms (producer clock) to validator commit, ms: "
    f"p50 {pct(50):.0f}, p95 {pct(95):.0f}, p99 {pct(99):.0f}, max {lat[-1]:.0f}"
)

import json
import os
import subprocess
from pathlib import Path

import pyarrow.parquet as pq
from tests.fakes import FakeSchemaCache

from wikistream import wire

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = json.loads((ROOT / "contracts/wiki.recentchange/v1/schema.avsc").read_text())
READER = wire.parse(SCHEMA)
CACHE = FakeSchemaCache({7: SCHEMA})
SALT = "m14-test-salt-0123456789"
H0 = 1797206400
H1, H2, H3 = H0 + 3600, H0 + 7200, H0 + 10800
DAY = "2026-12-14"
D2_02H = H0 + 2 * 86400 + 7200


def rec(event_id, wiki, kind, user, ts, bot=False, lo=None, ln=None):
    return {
        "event_id": event_id,
        "wiki": wiki,
        "type": kind,
        "namespace": 0,
        "title": "t",
        "user": user,
        "bot": bot,
        "minor": None,
        "timestamp": ts,
        "length_old": lo,
        "length_new": ln,
    }


F1 = [
    (rec("e1", "enwiki", "edit", "alice", H1 + 10, lo=100, ln=150), 100),
    (rec("e2", "enwiki", "edit", "bob", H1 + 20, lo=200, ln=180), 101),
    (rec("e3", "enwiki", "new", "alice", H1 + 30, ln=500), 102),
    (rec("e4", "dewiki", "edit", None, H1 + 40, bot=True, lo=10, ln=10), 104),
    (rec("e5", "dewiki", "log", "carol", H1 + 50), 105),
]
F2 = [
    (rec("e6", "enwiki", "edit", "alice", H2 + 5, lo=0, ln=30), 107),
    (rec("e1", "enwiki", "edit", "alice", H1 + 10, lo=100, ln=999), 150),
    (rec("e2", "enwiki", "edit", "bob", H1 + 20, lo=200, ln=180), 101),
]
F3 = [(rec("e7", "dewiki", "edit", "dave", H3 + 700, lo=0, ln=5), 112)]
F4 = [(rec("e8", "enwiki", "edit", "erin", H1 + 3000, lo=0, ln=10), 113)]
F5 = [(rec("e9", "enwiki", "edit", "alice", D2_02H), 115)]


def publish(stream, name, items, replay=0, produced=None):
    stream.publish_batch(
        name,
        [
            (
                wire.encode(7, READER, r),
                {
                    "event_id": r["event_id"],
                    "produced_at_ms": produced or r["timestamp"] * 1000 + 2000,
                    "src_offset": src,
                    "replay": replay,
                    "major": 1,
                },
            )
            for r, src in items
        ],
    )


def container_path(path):
    return str(path).replace(str(ROOT / "data/landing"), "/data/landing")


def run_spark(day, list_file, out):
    env = {**os.environ, "DCG_EDITOR_SALT": SALT}
    done = subprocess.run(
        ["docker", "compose", "--profile", "spark", "run", "--rm"]
        + ["-v", "/etc/passwd:/etc/passwd:ro", "spark", "/work/spark/daily.py"]
        + ["--day", day, "--files", container_path(list_file), "--out", container_path(out)],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, (
        done.stdout[-1500:]
        + "\n".join(x for x in done.stderr.splitlines() if " INFO " not in x)[-3000:]
    )
    return done


def read_daily(out):
    files = sorted(Path(out).glob("*.parquet"))
    if not files:
        return []
    table = pq.read_table(files, partitioning=None)
    return sorted(table.to_pylist(), key=lambda r: r["wiki"])

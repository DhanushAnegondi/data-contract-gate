"""Export the inputs of scripts/recompute_hourly.py and scan for raw editor names.

Reads rc.raw from offset 0 and keeps the records whose event hour is one of the given hours,
with `user` replaced by a salted hash and `title` dropped. Writes the mart rows for the same
hours. Then scans Postgres text columns and landing Parquet for any raw user name it saw.

  PG_DSN=... PG_ADMIN_DSN=... RABBITMQ_URL=... REGISTRY_URL=... LANDING_DIR=data/landing \
    uv run python scripts/export_recompute.py data/recompute 2026-12-14T03:00:00 ...
"""

import hashlib
import io
import json
import os
import secrets
import sys
from datetime import UTC, datetime
from pathlib import Path

import fastavro
import httpx
import psycopg
import pyarrow.parquet as pq
from psycopg import sql

from wikistream.rmq import Stream

out = Path(sys.argv[1])
hours = [datetime.fromisoformat(h).replace(tzinfo=UTC) for h in sys.argv[2:]]
hour_s = {int(h.timestamp()) for h in hours}
out.mkdir(parents=True, exist_ok=True)
salt = secrets.token_bytes(16)
registry = os.environ["REGISTRY_URL"]
readers = {}


def reader(schema_id):
    if schema_id not in readers:
        text = httpx.get(f"{registry}/schemas/ids/{schema_id}").json()["schema"]
        readers[schema_id] = fastavro.parse_schema(json.loads(text))
    return readers[schema_id]


with psycopg.connect(os.environ["PG_DSN"]) as conn:
    dlq = dict(
        conn.execute(
            "select src_offset, rule_id from ops.dlq_index where stage = 'validator'"
        ).fetchall()
    )
    mart = conn.execute(
        "select wiki, hour, events, edits, new_pages, bot_events, distinct_editors, bytes_delta,"
        " final, revision from mart.wiki_hourly where hour = any(%s) order by hour, wiki",
        [hours],
    ).fetchall()

stream = Stream(os.environ["RABBITMQ_URL"])
tail = stream.tail_offset("rc.raw")
users = set()
read = kept = undecodable = 0
with (out / "rc_raw_final_hours.jsonl").open("w") as f:
    for d in stream.read_range("rc.raw", 0, tail):
        read += 1
        body = d.body
        if len(body) < 5 or body[0] != 0:
            undecodable += 1
            continue
        schema_id = int.from_bytes(body[1:5], "big")
        try:
            rec = fastavro.schemaless_reader(io.BytesIO(body[5:]), reader(schema_id))
        except Exception:  # noqa: BLE001 - any decode failure counts as undecodable
            undecodable += 1
            continue
        if rec["user"] is not None:
            users.add(rec["user"])
        if rec["timestamp"] - rec["timestamp"] % 3600 not in hour_s:
            continue
        kept += 1
        user = rec.pop("user")
        rec.pop("title")
        rec["editor_hash"] = (
            None if user is None else hashlib.sha256(salt + user.encode()).hexdigest()[:32]
        )
        rec["offset"] = d.offset
        rec["produced_at_ms"] = d.headers.get("produced_at_ms")
        rec["schema_id"] = schema_id
        rec["validator_dlq_rule"] = dlq.get(d.offset)
        f.write(json.dumps(rec, sort_keys=True) + "\n")
stream.close()

MART_COLUMNS = (
    "wiki",
    "hour",
    "events",
    "edits",
    "new_pages",
    "bot_events",
    "distinct_editors",
    "bytes_delta",
    "final",
    "revision",
)
with (out / "mart_wiki_hourly_final_hours.jsonl").open("w") as f:
    for row in mart:
        rec = dict(zip(MART_COLUMNS, row, strict=True))
        rec["hour"] = rec["hour"].isoformat()
        f.write(json.dumps(rec, sort_keys=True) + "\n")

print(f"rc.raw read offset 0..{tail} (exclusive): {read} records, undecodable {undecodable}")
print(f"records with event hour in {[h.isoformat() for h in hours]}: {kept}")
print(f"mart.wiki_hourly rows for those hours: {len(mart)}, final: {sum(1 for r in mart if r[8])}")
print(f"distinct raw user names seen in rc.raw (held in memory only): {len(users)}")

hits = 0
with psycopg.connect(os.environ["PG_ADMIN_DSN"]) as conn:
    cols = conn.execute(
        "select table_schema, table_name, column_name from information_schema.columns"
        " where table_schema in ('ops', 'mart', 'public')"
        " and data_type in ('text', 'character varying', 'jsonb', 'json')"
    ).fetchall()
    scanned = 0
    for schema, table, column in cols:
        q = sql.SQL("select {c}::text from {t} where {c} is not null").format(
            c=sql.Identifier(column), t=sql.Identifier(schema, table)
        )
        for (value,) in conn.execute(q):
            scanned += 1
            if value in users or any(u in value for u in users if len(u) >= 6):
                hits += 1
                print(f"  postgres hit in {schema}.{table}.{column}")
print(f"postgres: {len(cols)} text/json columns, {scanned} values scanned, user-name hits {hits}")

landing = Path(os.environ["LANDING_DIR"]) / "wiki-recentchange"
files = sorted(landing.rglob("*.parquet"))
pq_hits = pq_rows = 0
names = set()
for path in files:
    table = pq.read_table(path)
    names.update(table.column_names)
    pq_rows += table.num_rows
    for column in table.column_names:
        if str(table.schema.field(column).type) == "string":
            pq_hits += sum(1 for v in table.column(column).to_pylist() if v in users)
print(f"parquet: {len(files)} files, {pq_rows} rows, columns {sorted(names)}")
print(f"parquet: user-name hits in string columns {pq_hits}")
print(f"parquet: 'user' column present: {'user' in names}")

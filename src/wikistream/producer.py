import argparse
import hashlib
import json
import os
import time
from collections.abc import Iterable, Iterator, Sequence
from itertools import chain
from pathlib import Path

import httpx
import psycopg

from wikistream import wire
from wikistream.rmq import Stream
from wikistream.schemas import SchemaCache, load_contract, v1_dir

BATCH_MAX, BATCH_WAIT_S, STATE_EVERY_S = 100, 0.1, 1.0
UNSAVED_MAX = 100_000
PG_CONNECT_TIMEOUT_S = 5
SSE_TIMEOUT_S = 60
BACKOFF_FIRST_S, BACKOFF_MAX_S = 1, 60
Message = tuple[bytes, dict[str, object]]


def to_record(event: dict) -> dict:
    length = event.get("length") or {}
    return {
        "event_id": event["meta"]["id"],
        "wiki": event["wiki"],
        "type": event["type"],
        "namespace": event["namespace"],
        "title": event["title"],
        "user": event.get("user"),
        "bot": event["bot"],
        "minor": event.get("minor"),
        "timestamp": event["timestamp"],
        "length_old": length.get("old"),
        "length_new": length.get("new"),
    }


def _p01(line: str, event_id: str | None, error: Exception, schema_id: int, produced_at_ms: int):
    key = event_id or hashlib.sha256(line.encode()).hexdigest()
    return line.encode(), {
        "produced_at_ms": produced_at_ms,
        "contract": "wiki-recentchange",
        "major": 1,
        "dlq_key": f"producer:sse:{key}",
        "stage": "producer",
        "input_stream": "sse",
        "rule_id": "P01",
        "error": f"{type(error).__name__}: {error}"[:500],
        "schema_id": schema_id,
        "failed_at_ms": int(time.time() * 1000),
    }


def encode_events(
    lines: Iterable[str], schema_id: int, schema: wire.ParsedSchema, produced_at_ms: int
) -> tuple[list[Message], list[Message]]:
    raw, dead = [], []
    for line in lines:
        event_id = None
        try:
            event = json.loads(line)
            event_id = event.get("meta", {}).get("id")
            if event["meta"].get("domain") == "canary":
                continue
            record = to_record(event)
            body = wire.encode(schema_id, schema, record)
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            dead.append(_p01(line, event_id, e, schema_id, produced_at_ms))
            continue
        raw.append(
            (
                body,
                {
                    "event_id": record["event_id"],
                    "produced_at_ms": produced_at_ms,
                    "contract": "wiki-recentchange",
                    "major": 1,
                },
            )
        )
    return raw, dead


def _save(conn, dead: Sequence[Message], last_event_id: str | None) -> None:
    with conn.transaction():
        conn.cursor().executemany(
            "insert into ops.dlq_index"
            " (dlq_key, stage, input_stream, rule_id, schema_id, failed_at)"
            " values (%s, 'producer', 'sse', 'P01', %s, now()) on conflict (dlq_key) do nothing",
            [(h["dlq_key"], h["schema_id"]) for _, h in dead],
        )
        if last_event_id is not None:
            conn.execute(
                "insert into ops.producer_state (source, last_event_id, updated_at)"
                " values ('recentchange', %s, now()) on conflict (source) do update"
                " set last_event_id = excluded.last_event_id, updated_at = excluded.updated_at",
                (last_event_id,),
            )


END = (None, None)  # appended after a clean close: flush the batch and save state


def sse_events(url: str, headers: dict[str, str]) -> Iterator[tuple[str | None, str]]:
    with httpx.stream("GET", url, headers=headers, timeout=SSE_TIMEOUT_S) as r:
        r.raise_for_status()
        event_id, data = None, []
        for line in r.iter_lines():
            if not line:
                if data:
                    yield event_id, "\n".join(data)
                data = []
                continue
            field, _, value = line.partition(":")
            if field == "id":
                event_id = value.removeprefix(" ")
            elif field == "data":
                data.append(value.removeprefix(" "))


def main(argv: Sequence[str] | None = None) -> int:
    argparse.ArgumentParser(prog="wikistream produce").parse_args(argv)
    try:
        _, props = load_contract(v1_dir())
        url, ua = os.environ["WIKI_SSE_URL"], os.environ["WIKI_UA"]
        schema = json.loads((v1_dir() / props["schemaFile"]).read_text())
        cache = SchemaCache(
            os.environ["REGISTRY_URL"],
            Path(os.environ["SCHEMA_CACHE_DIR"]),
            props["registrySubject"],
        )
        schema_id = cache.id_for(schema)
    except (KeyError, OSError) as e:
        print(f"produce: config: {e}")
        return 2
    raw_stream, _, dlq = props["streams"]
    parsed = wire.parse(schema)
    stream = Stream(os.environ["RABBITMQ_URL"])
    dsn = os.environ["PG_DSN"]
    conn = psycopg.connect(dsn, autocommit=True, connect_timeout=PG_CONNECT_TIMEOUT_S)
    row = conn.execute(
        "select last_event_id from ops.producer_state where source = 'recentchange'"
    ).fetchone()
    last_id = row[0] if row else None
    unsaved: list[Message] = []
    saved, dirty, delay = time.monotonic(), False, BACKOFF_FIRST_S
    while True:
        headers = {"User-Agent": ua, "Accept": "text/event-stream"}
        if last_id:
            headers["Last-Event-ID"] = last_id
        batch, batch_id, started = [], None, time.monotonic()
        try:
            for event_id, data in chain(sse_events(url, headers), [END]):
                end = data is None
                if not end:
                    delay = BACKOFF_FIRST_S
                    batch.append(data)
                    batch_id = event_id or batch_id
                full = len(batch) >= BATCH_MAX or time.monotonic() - started >= BATCH_WAIT_S
                if batch and (end or full):
                    good, dead = encode_events(batch, schema_id, parsed, int(time.time() * 1000))
                    stream.publish_batch(dlq, dead)
                    stream.publish_batch(raw_stream, good)
                    last_id, batch, started = batch_id or last_id, [], time.monotonic()
                    unsaved += dead
                    if len(unsaved) > UNSAVED_MAX:
                        lost = len(unsaved) - UNSAVED_MAX
                        unsaved = unsaved[lost:]
                        print(f"produce: WARN dropped {lost} unsaved dead letters, postgres down")
                    dirty = True
                if dirty and (end or time.monotonic() - saved >= STATE_EVERY_S):
                    try:
                        if conn.closed:
                            conn = psycopg.connect(
                                dsn, autocommit=True, connect_timeout=PG_CONNECT_TIMEOUT_S
                            )
                        _save(conn, unsaved, last_id)
                        unsaved, dirty = [], False
                    except psycopg.OperationalError as e:
                        print(f"produce: postgres down ({type(e).__name__}); rc.raw goes on")
                    saved = time.monotonic()
            reason = "ended"
        except httpx.HTTPStatusError as e:
            reason = f"HTTP {e.response.status_code}"
        except httpx.HTTPError as e:
            reason = f"cut ({type(e).__name__})"
        print(f"produce: SSE {reason}; retry in {delay}s from {last_id}")
        time.sleep(delay)
        delay = min(delay * 2, BACKOFF_MAX_S)

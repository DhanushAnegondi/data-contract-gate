import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import pika
import psycopg
import pytest
import yaml
from psycopg import sql
from tests.registry import drop_subjects

from wikistream import halt, producer, reconcile, replay, validator, wire
from wikistream.rmq import Stream

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
AMQP = os.environ.get("RABBITMQ_URL", "amqp://dcg:dcg_dev_rabbit@127.0.0.1:5672/%2F")
REGISTRY = os.environ.get("REGISTRY_URL", "http://127.0.0.1:8080/apis/ccompat/v7")
ADMIN = os.environ.get("PG_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg")
P = 1_797_211_960_000


def register(subject, schema):
    r = httpx.post(f"{REGISTRY}/subjects/{subject}/versions", json={"schema": json.dumps(schema)})
    r.raise_for_status()
    return r.json()["id"]


@pytest.fixture
def env(tmp_path, monkeypatch):
    tag = uuid.uuid4().hex[:8]
    db = f"m13_{tag}"
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("create database {}").format(sql.Identifier(db)))
    dsn = ADMIN.rsplit("/", 1)[0] + "/" + db
    migrated = subprocess.run(
        ["bash", "docker/migrate.sh"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env={**os.environ, "MIGRATE_DB": db},
    )
    assert migrated.returncode == 0, migrated.stderr
    src = ROOT / "contracts/wiki.recentchange/v1"
    v1 = tmp_path / "contracts/wiki.recentchange/v1"
    shutil.copytree(src, v1)
    contract = yaml.safe_load((src / "contract.yaml").read_text())
    names = [f"m13-{tag}.raw", f"m13-{tag}.clean", f"m13-{tag}.dlq"]
    for prop in contract["customProperties"]:
        if prop["property"] == "registrySubject":
            prop["value"] = f"m13-{tag}.v1"
        if prop["property"] == "streams":
            prop["value"] = names
    (v1 / "contract.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
    schema = json.loads((src / "schema.avsc").read_text())
    for k, v in {
        "PG_DSN": dsn,
        "RABBITMQ_URL": AMQP,
        "REGISTRY_URL": REGISTRY,
        "SCHEMA_CACHE_DIR": str(tmp_path / "cache"),
        "CONTRACTS_DIR": str(tmp_path / "contracts"),
        "GIT_SHA": "abc1234",
    }.items():
        monkeypatch.setenv(k, v)
    stream = Stream(AMQP)
    for name in names:
        stream.declare(name, "1D", 100_000_000)
    yield SimpleNamespace(
        dsn=dsn,
        dir=v1,
        raw=names[0],
        clean=names[1],
        dlq=names[2],
        tag=tag,
        schema=schema,
        schema_id=register(f"m13-{tag}.v1", schema),
        stream=stream,
    )
    stream.close()
    drop_subjects(REGISTRY, [f"m13-{tag}.v1", f"m13-{tag}.other"])
    ch = pika.BlockingConnection(pika.URLParameters(AMQP)).channel()
    for name in names:
        ch.queue_delete(name)
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(db)))


def fixture_lines(n):
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    return [line[6:] for line in text.splitlines() if line.startswith("data: ")][:n]


def slice_lines():
    lines = fixture_lines(11)
    event = json.loads(lines[10])
    lines[10] = json.dumps(event | {"timestamp": event["timestamp"] * 1000})
    return lines


def produce(env, lines):
    raw, dead = producer.encode_events(lines, env.schema_id, wire.parse(env.schema), P)
    assert dead == []
    env.stream.publish_batch(env.raw, raw)


def validate(env, stop_after, conn=None):
    with psycopg.connect(env.dsn, autocommit=True) as own:
        return validator.run(validator.context(env.dir), env.stream, conn or own, stop_after)


def read(env, name):
    return list(env.stream.read_range(name, 0, env.stream.tail_offset(name)))


def scalar(env, query):
    with psycopg.connect(env.dsn) as c:
        return c.execute(query).fetchone()[0]


def test_first_slice_ten_clean_one_r006_reconcile_passes_then_foreign_id_is_d02(env):
    produce(env, slice_lines())
    assert validate(env, 10) == 0
    clean, dlq = read(env, env.clean), read(env, env.dlq)
    assert [(d.headers["src_offset"], d.headers["replay"]) for d in clean] == [
        (i, 0) for i in range(10)
    ]
    assert {d.headers["validator"] for d in clean} == {"abc1234"}
    assert [(d.headers["rule_id"], d.headers["dlq_key"], d.headers["src_offset"]) for d in dlq] == [
        ("R006", f"validator:{env.raw}:10", 10)
    ]
    assert reconcile.main(["--from", "0", "--to", "11"]) == 0
    foreign = register(f"m13-{env.tag}.other", {**env.schema, "name": "Other"})
    raw, _ = producer.encode_events(fixture_lines(1), foreign, wire.parse(env.schema), P)
    env.stream.publish_batch(env.raw, raw)
    assert validate(env, 11) == 0
    assert [(d.headers["rule_id"], d.headers["schema_id"]) for d in read(env, env.dlq)][1:] == [
        ("D02", foreign)
    ]
    assert reconcile.main(["--from", "0", "--to", "12"]) == 0
    assert reconcile.main(["--from", "0", "--to", "13"]) == 0


def test_crash_after_confirms_before_commit_repeats_the_window_and_reconciles(env, monkeypatch):
    produce(env, slice_lines())
    real_commit = validator._commit

    def crash(*args, **kwargs):
        raise RuntimeError("killed after confirms, before commit")

    monkeypatch.setattr(validator, "_commit", crash)
    with pytest.raises(RuntimeError, match="killed"):
        validate(env, 10)
    monkeypatch.setattr(validator, "_commit", real_commit)
    assert validate(env, 10) == 0
    clean = read(env, env.clean)
    assert (len(clean), len({d.headers["event_id"] for d in clean})) == (20, 10)
    assert len(read(env, env.dlq)) == 2
    assert scalar(env, "select count(*) from ops.dlq_index") == 1
    assert reconcile.main(["--from", "0", "--to", "11"]) == 0


def test_second_validator_exits_4_on_the_lock_and_a_stale_one_on_the_fence(env, monkeypatch):
    produce(env, slice_lines())
    with psycopg.connect(env.dsn, autocommit=True) as first:
        assert validator.lock(first, env.raw) is True
        assert validator.main(["--contract", str(env.dir)]) == 4
    assert validate(env, 10) == 0
    monkeypatch.setattr(validator, "_next_offset", lambda conn, stream: 5)
    assert validate(env, 10) == 4
    assert scalar(env, "select count(*) from ops.stream_commit") == 1


def test_breaker_halts_then_resume_drains_10k_bad_and_1k_good_without_a_second_halt(env):
    event = json.loads(fixture_lines(1)[0])
    bad = json.dumps(event | {"timestamp": event["timestamp"] * 1000})
    good = json.dumps(event)
    for lines in ([bad] * 1000 for _ in range(10)):
        produce(env, lines)
    produce(env, [good] * 1000)
    assert validate(env, 10_999) == validator.HALTED
    assert scalar(env, "select count(*) from ops.halt where closed_at is null") == 1
    assert scalar(env, "select count(*) from ops.alert where severity = 'page'") == 1
    assert len(read(env, env.clean)) == 0
    args = ["--contract", "wiki-recentchange", "--suppress-until", "9999", "--note", "fixed"]
    assert halt.resume_main(args) == 0
    assert halt.resume_main(args) == 1
    assert validate(env, 10_999) == 0
    assert scalar(env, "select count(*) from ops.halt") == 1
    assert scalar(env, "select count(*) from ops.dlq_index where rule_id = 'R006'") == 10_000
    assert len(read(env, env.clean)) == 1000
    assert reconcile.main(["--from", "0", "--to", "11000"]) == 0


def test_replay_publishes_a_fixed_record_once_even_when_rc_dlq_holds_it_twice(env):
    produce(env, slice_lines())
    assert validate(env, 10) == 0
    copy = read(env, env.dlq)[0]
    env.stream.publish_batch(env.dlq, [(copy.body, copy.headers)])
    args = ["--contract", str(env.dir), "--rule", "R006"]
    assert replay.main(args) == 0
    assert len(read(env, env.clean)) == 10
    assert replay.main([*args, "--fix", "ts_ms_to_s"]) == 0
    assert replay.main([*args, "--fix", "ts_ms_to_s"]) == 0
    clean = read(env, env.clean)
    assert len(clean) == 11
    last = clean[-1]
    assert (last.headers["replay"], last.headers["fix"], last.headers["src_offset"]) == (
        1,
        "ts_ms_to_s",
        10,
    )
    reader = validator.context(env.dir)
    _, record = wire.decode(last.body, reader.cache, reader.reader)
    assert record["timestamp"] == json.loads(fixture_lines(11)[10])["timestamp"]
    assert scalar(env, "select count(*) from ops.dlq_index where triage = 'replayed'") == 1
    assert reconcile.main(["--from", "0", "--to", "11"]) == 0


def test_sparse_raw_offsets_validate_commit_and_reconcile_against_offsets_read(env):
    ch = pika.BlockingConnection(pika.URLParameters(AMQP)).channel()
    ch.queue_delete(env.raw)
    ch.queue_declare(
        env.raw,
        durable=True,
        arguments={"x-queue-type": "stream", "x-stream-max-segment-size-bytes": 4096},
    )
    lines = fixture_lines(200)
    for start in range(0, 200, 20):
        produce(env, lines[start : start + 20])
    tail = env.stream.tail_offset(env.raw)
    assert tail > 200
    assert validate(env, tail - 1) == 0
    assert len(read(env, env.clean)) == 200
    assert scalar(env, "select sum(n_in) from ops.stream_commit") == 200
    assert reconcile.main(["--from", "0", "--to", str(tail)]) == 0
    assert reconcile.main(["--from", "0", "--to", str(tail + 1)]) == 0


def test_reconcile_reads_rc_clean_only_from_the_commit_before_the_range(env, monkeypatch):
    junk = [(b"junk", {"src_offset": 10, "replay": 0, "event_id": "junk"})]
    env.stream.publish_batch(env.clean, junk)
    time.sleep(2.5)
    produce(env, slice_lines()[:5])
    assert validate(env, 4) == 0
    produce(env, slice_lines()[5:])
    assert validate(env, 10) == 0
    monkeypatch.setattr(reconcile, "MARGIN_S", 1, raising=False)
    assert reconcile.main(["--from", "5", "--to", "11"]) == 0
    assert reconcile.main(["--from", "0", "--to", "11"]) == 1

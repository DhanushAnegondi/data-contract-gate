import json
import os
import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import pika
import psycopg
import pytest
import yaml
from psycopg import sql
from tests.fakes import webhook
from tests.integration.test_failure_paths import fence_race, locks_seen_across_a_postgres_restart
from tests.registry import drop_subjects

from wikistream import ledger, producer, sunset, translate, wire
from wikistream.rmq import PublishNotConfirmed, Stream

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
AMQP = os.environ.get("RABBITMQ_URL", "amqp://dcg:dcg_dev_rabbit@127.0.0.1:5672/%2F")
REGISTRY = os.environ.get("REGISTRY_URL", "http://127.0.0.1:8080/apis/ccompat/v7")
ADMIN = os.environ.get("PG_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg")
P = 1_797_211_960_000
OPS = (ROOT / "sql/migrations/0002_ops.sql").read_text()


def register(subject, schema):
    r = httpx.post(f"{REGISTRY}/subjects/{subject}/versions", json={"schema": json.dumps(schema)})
    r.raise_for_status()
    return r.json()["id"]


def retarget(path, subject, streams):
    contract = yaml.safe_load(path.read_text())
    for prop in contract["customProperties"]:
        if prop["property"] == "registrySubject":
            prop["value"] = subject
        if prop["property"] == "streams":
            prop["value"] = streams
    path.write_text(yaml.safe_dump(contract, sort_keys=False))


@pytest.fixture
def env(tmp_path, monkeypatch):
    tag = uuid.uuid4().hex[:8]
    db = f"m18_{tag}"
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("create database {}").format(sql.Identifier(db)))
    dsn = ADMIN.rsplit("/", 1)[0] + "/" + db
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("create schema ops")
        c.execute(OPS)
        c.execute("alter table ops.stream_commit drop constraint n_in_matches_range")
    base = tmp_path / "contracts/wiki.recentchange"
    shutil.copytree(ROOT / "contracts/wiki.recentchange", base)
    names = [f"t-{tag}.clean", f"t-{tag}.v2.clean", f"t-{tag}.dlq"]
    retarget(base / "v1/contract.yaml", f"t-{tag}.v1", ["t.raw", names[0], names[2]])
    retarget(base / "v2/contract.yaml", f"t-{tag}.v2", ["t.raw", names[1], names[2]])
    for k, v in {
        "PG_DSN": dsn,
        "RABBITMQ_URL": AMQP,
        "REGISTRY_URL": REGISTRY,
        "SCHEMA_CACHE_DIR": str(tmp_path / "cache"),
        "CONTRACTS_DIR": str(tmp_path / "contracts"),
    }.items():
        monkeypatch.setenv(k, v)
    stream = Stream(AMQP)
    for name in names:
        stream.declare(name, "1D", 100_000_000)
    v1 = json.loads((base / "v1/schema.avsc").read_text())
    v2 = json.loads((base / "v2/schema.avsc").read_text())
    register(f"t-{tag}.v1", v1)
    register(f"t-{tag}.v2", v2)
    yield SimpleNamespace(
        dsn=dsn,
        base=base,
        clean=names[0],
        out=names[1],
        dlq=names[2],
        stream=stream,
        v1_id=register(f"t-{tag}.v1", v1),
        v1=wire.parse(v1),
        ctx=translate.context(base / "v1", base / "v2"),
    )
    stream.close()
    drop_subjects(REGISTRY, [f"t-{tag}.v1", f"t-{tag}.v2"])
    ch = pika.BlockingConnection(pika.URLParameters(AMQP)).channel()
    for name in names:
        ch.queue_delete(name)
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(db)))


def fixture_records(n):
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    lines = [line[6:] for line in text.splitlines() if line.startswith("data: ")][:n]
    return [producer.to_record(json.loads(line)) for line in lines]


def put_clean(env, records, first_root=0):
    env.stream.publish_batch(
        env.clean,
        [
            (
                wire.encode(env.v1_id, env.v1, r),
                {
                    "event_id": r["event_id"],
                    "produced_at_ms": P,
                    "contract": "wiki-recentchange",
                    "major": 1,
                    "src_stream": "t.raw",
                    "src_offset": first_root + i,
                    "replay": 0,
                },
            )
            for i, r in enumerate(records)
        ],
    )


def read(env, name):
    return list(env.stream.read_range(name, 0, env.stream.tail_offset(name)))


def rows(env, query, *params):
    with psycopg.connect(env.dsn) as c:
        return c.execute(query, params).fetchall()


def run(env, stop_after):
    with psycopg.connect(env.dsn, autocommit=True) as conn:
        return translate.run(env.ctx, env.stream, conn, stop_after)


def test_translator_lands_v2_and_sends_the_t01_record_to_dlq(env):
    recs = fixture_records(5)
    recs[3] = recs[3] | {"timestamp": 0}
    put_clean(env, recs, first_root=100)
    assert run(env, 4) == 0
    out = read(env, env.out)
    cache = SimpleNamespace(by_id=lambda i: env.ctx.v2_schema)
    decoded = [wire.decode(d.body, cache, env.ctx.v2_schema)[1] for d in out]
    assert [r["event_ts"] for r in decoded] == [
        1797211900000,
        1797211900000,
        1797211901000,
        recs[4]["timestamp"] * 1000,
    ]
    assert [d.headers["src_offset"] for d in out] == [100, 101, 102, 104]
    assert [d.headers["translated_from"] for d in out] == [f"{env.clean}:{i}" for i in (0, 1, 2, 4)]
    (dead,) = read(env, env.dlq)
    assert dead.headers["dlq_key"] == f"translator:{env.clean}:3"
    assert dead.headers["src_offset"] == 103
    assert rows(env, "select dlq_key, stage, src_offset, rule_id from ops.dlq_index") == [
        (f"translator:{env.clean}:3", "translator", 103, "T01")
    ]
    assert rows(
        env,
        "select consumer_id, first_offset, last_offset, n_in, n_out, n_dlq from ops.stream_commit",
    ) == [("translator-v2", 0, 4, 5, 4, 1)]
    assert rows(env, "select consumer_id, major from ops.consumer_version") == [
        ("translator-v2", 1)
    ]


def test_restart_after_a_crash_repeats_only_the_uncommitted_window(env, monkeypatch):
    recs = fixture_records(10)
    put_clean(env, recs[:5])
    assert run(env, 4) == 0
    put_clean(env, recs[5:], first_root=5)

    def crash(*_):
        raise RuntimeError("killed between publish and commit")

    with monkeypatch.context() as m:
        m.setattr(translate, "commit", crash)
        with pytest.raises(RuntimeError):
            run(env, 9)
    assert len(read(env, env.out)) == 10
    assert run(env, 9) == 0
    ids = [d.headers["event_id"] for d in read(env, env.out)]
    assert len(ids) == 15
    assert ids[:5] == [r["event_id"] for r in recs[:5]]
    assert ids[5:10] == ids[10:15] == [r["event_id"] for r in recs[5:]]
    assert rows(env, "select first_offset, last_offset from ops.stream_commit order by 1") == [
        (0, 4),
        (5, 9),
    ]


def test_fence_is_first_offset_above_the_max_so_sparse_offsets_commit(env):
    def window(first, last, n_out):
        return translate.Window(first, last, n_out, [])

    with psycopg.connect(env.dsn, autocommit=True) as conn:
        assert translate.commit(conn, env.ctx, window(0, 9, 10))
        assert translate.commit(conn, env.ctx, window(12, 20, 7))
        assert not translate.commit(conn, env.ctx, window(20, 25, 3))
        assert not translate.commit(conn, env.ctx, window(15, 18, 2))
        assert translate.commit(conn, env.ctx, window(21, 21, 1))
    assert rows(
        env, "select first_offset, last_offset, n_in from ops.stream_commit order by 1"
    ) == [
        (0, 9, 10),
        (12, 20, 7),
        (21, 21, 1),
    ]
    with ledger.lock(env.dsn, translate.CONSUMER, env.clean):
        assert ledger.lock(env.dsn, translate.CONSUMER, env.clean) is None


def test_two_translators_with_overlapping_windows_commit_only_the_first(env):
    def commit(conn, first, last):
        return translate.commit(conn, env.ctx, translate.Window(first, last, 6, []))

    assert fence_race(env.dsn, commit, (0, 5), (3, 8)) == {"b": False}
    assert rows(env, "select first_offset, last_offset from ops.stream_commit") == [(0, 5)]


def translate_args(env):
    return ["--from-contract", str(env.base / "v1"), "--to-contract", str(env.base / "v2")]


def test_the_translator_takes_its_session_lock_again_after_its_connection_dies(env, monkeypatch):
    seen = locks_seen_across_a_postgres_restart(
        env.dsn, monkeypatch, translate, translate_args(env)
    )
    assert seen == [1, 1]


def test_translator_main_retries_publish_not_confirmed_as_transient(env, monkeypatch):
    calls = []

    def run(ctx, stream, conn, stop_after=None):
        calls.append(1)
        if len(calls) == 1:
            raise PublishNotConfirmed("nack")
        return translate.FENCED

    monkeypatch.setattr(translate, "run", run)
    monkeypatch.setattr(translate.time, "sleep", lambda s: None)
    assert translate.main(translate_args(env)) == translate.FENCED
    assert len(calls) == 2


def test_sunset_check_and_retire_follow_dates_heartbeats_and_migrated_to(env, capsys):
    def alerts():
        return rows(env, "select severity, owner, check_id from ops.alert order by dedup_key")

    consumers = env.base / "v1/consumers.yaml"
    sunset.seen_main(["--id", "spark-daily", "--contract", "wiki-recentchange", "--major", "1"])
    sunset.seen_main(["--id", "translator-v2", "--contract", "wiki-recentchange", "--major", "1"])
    sunset.seen_main(["--id", "lander", "--contract", "wiki-recentchange", "--major", "2"])
    check = ["--contract", "wiki-recentchange", "--today"]
    assert sunset.check_main([*check, "2027-03-06"]) == 0
    assert alerts() == []
    assert sunset.check_main([*check, "2027-03-10"]) == 0
    assert sunset.check_main([*check, "2027-03-10"]) == 0
    assert alerts() == [("warn", "wiki-analytics-oncall", "sunsetDate")]
    assert sunset.check_main([*check, "2027-03-14"]) == 0
    assert sorted(a[:2] for a in alerts()) == [
        ("page", "wiki-analytics-oncall"),
        ("page", "wiki-ingest-oncall"),
        ("warn", "wiki-analytics-oncall"),
    ]
    with psycopg.connect(env.dsn, autocommit=True) as c:
        c.execute("update ops.consumer_version set last_seen_at = now() - interval '2 days'")
    assert sunset.check_main([*check, "2027-03-15"]) == 0
    assert len(alerts()) == 3
    for stranger in ("dash2", "validator"):
        sunset.seen_main(["--id", stranger, "--contract", "wiki-recentchange", "--major", "1"])
    assert sunset.check_main([*check, "2027-03-15"]) == 0
    assert [a[:2] for a in alerts() if a[2] == "sunsetDate"].count(
        ("warn", "wiki-ingest-oncall")
    ) == 1

    retire = ["--contract", "wiki-recentchange", "--major", "1", "--today"]
    assert sunset.retire_main([*retire, "2027-03-13"]) == 1
    assert sunset.retire_main([*retire, "2027-03-14"]) == 1
    assert "lander lacks migrated_to: 2" in capsys.readouterr().out
    doc = yaml.safe_load(consumers.read_text())
    for c in doc["consumers"]:
        c["migrated_to"] = 2
    consumers.write_text(yaml.safe_dump(doc, sort_keys=False))
    assert sunset.retire_main([*retire, "2027-03-13"]) == 1
    assert sunset.retire_main([*retire, "2027-03-14"]) == 0
    assert rows(env, "select severity, check_id from ops.alert where check_id = 'retire'") == [
        ("info", "retire")
    ]
    assert yaml.safe_load((env.base / "v1/contract.yaml").read_text())["status"] == "active"


def test_a_page_severity_sunset_alert_reaches_the_webhook(env, monkeypatch):
    sunset.seen_main(["--id", "spark-daily", "--contract", "wiki-recentchange", "--major", "1"])
    with webhook() as (url, got):
        monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
        assert sunset.check_main(["--contract", "wiki-recentchange", "--today", "2027-03-14"]) == 0
    assert sorted((a["severity"], a["owner"], a["check_id"]) for _, _, a in got) == [
        ("page", "wiki-analytics-oncall", "sunsetDate"),
        ("page", "wiki-ingest-oncall", "sunsetDate"),
    ]

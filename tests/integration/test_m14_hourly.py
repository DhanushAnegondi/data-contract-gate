import dataclasses
import os
import uuid
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from psycopg import sql
from tests.fakes import FakeStream
from tests.spark.dataset import CACHE, F1, F2, F3, F4, H1, H2, H3, READER, SALT, publish, rec

from wikistream import hourly, lander, landing

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
ADMIN = os.environ.get("PG_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg")
DESIGN = (ROOT / "docs/design.md").read_text()
DDL = DESIGN[DESIGN.index("```sql", DESIGN.index("## 9.")) + 6 :].split("```")[0]
MART = (
    "select wiki, extract(epoch from hour)::bigint, events, edits, new_pages, bot_events,"
    " distinct_editors, bytes_delta, final, revision from mart.wiki_hourly order by hour, wiki"
)


class Crash(Exception): ...


@pytest.fixture
def env(tmp_path, monkeypatch):
    db = f"m14_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("create database {}").format(sql.Identifier(db)))
    dsn = ADMIN.rsplit("/", 1)[0] + "/" + db
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(DDL)
    monkeypatch.setenv("PG_DSN", dsn)
    stream = FakeStream()
    ctx = lander.Context("rc.clean", CACHE, READER, tmp_path / "land", SALT.encode())
    with psycopg.connect(dsn, autocommit=True) as conn:
        yield SimpleNamespace(conn=conn, stream=stream, ctx=ctx, dsn=dsn, root=tmp_path / "land")
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(
            sql.SQL("drop database {} with (force)").format(sql.Identifier(db)),
        )


def land(env, items, ctx=None, **kw):
    publish(env.stream, "rc.clean", items, **kw)
    stop = env.stream.tail_offset("rc.clean") - 1
    return lander.run(ctx or env.ctx, env.stream, env.conn, stop_after=stop)


def mart(env):
    return env.conn.execute(MART).fetchall()


def snapshot(env):
    return env.conn.execute(
        "select wiki, hour, xmin::text from mart.wiki_hourly order by 1, 2"
    ).fetchall()


def test_hourly_counts_flip_final_and_restate_only_final_rows(env):
    assert land(env, F1) == 0
    assert land(env, F2) == 0
    assert hourly.main(["--once"]) == 0
    assert mart(env) == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0, False, 1),
        ("enwiki", H1, 3, 2, 1, 0, 2, 530, False, 1),
        ("enwiki", H2, 1, 1, 0, 0, 1, 30, False, 1),
    ]
    before = snapshot(env)
    assert hourly.main(["--once"]) == 0
    assert (
        hourly.main(
            ["--once", "--rebuild", "--from-hour", "2026-12-14T01", "--to-hour", "2026-12-14T02"]
        )
        == 0
    )
    assert snapshot(env) == before

    assert land(env, F3) == 0
    assert hourly.main(["--once"]) == 0
    assert mart(env) == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0, True, 1),
        ("enwiki", H1, 3, 2, 1, 0, 2, 530, True, 1),
        ("enwiki", H2, 1, 1, 0, 0, 1, 30, True, 1),
        ("dewiki", H3, 1, 1, 0, 0, 1, 5, False, 1),
    ]

    assert land(env, F4) == 0
    assert hourly.main(["--once"]) == 0
    assert mart(env)[1] == ("enwiki", H1, 4, 3, 1, 0, 3, 540, True, 2)
    assert [r[-1] for r in mart(env)] == [1, 2, 1, 1]
    (value,) = env.conn.execute(
        "select value from ops.job_watermark where job = 'hourly'"
    ).fetchone()
    assert value == env.conn.execute("select max(file_id) from ops.landing_file").fetchone()[0]


def test_a_duplicate_flush_counts_once(env):
    land(env, F1)
    land(env, F1)
    assert hourly.main(["--once"]) == 0
    assert [r[:8] for r in mart(env)] == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0),
        ("enwiki", H1, 3, 2, 1, 0, 2, 530),
    ]
    assert env.conn.execute("select count(*) from ops.landing_file").fetchone()[0] == 2


def test_crash_after_rename_before_manifest_insert_counts_once(env, monkeypatch):
    publish(env.stream, "rc.clean", F1)

    def boom(*args, **kwargs):
        raise Crash

    with monkeypatch.context() as m:
        m.setattr(lander, "commit", boom)
        with pytest.raises(Crash):
            lander.run(env.ctx, env.stream, env.conn, stop_after=4)
    orphans = set(env.root.rglob("*.parquet"))
    assert len(orphans) == 1
    assert env.conn.execute("select count(*) from ops.landing_file").fetchone()[0] == 0
    assert env.conn.execute("select count(*) from ops.stream_commit").fetchone()[0] == 0

    small = dataclasses.replace(env.ctx, flush_max=2)
    assert lander.run(small, env.stream, env.conn, stop_after=4) == 0
    listed = {Path(p) for (p,) in env.conn.execute("select path from ops.landing_file")}
    assert len(listed) == 3
    assert orphans.isdisjoint(listed) and all(p.exists() for p in orphans)
    assert env.conn.execute(
        "select n_in from ops.stream_commit order by first_offset"
    ).fetchall() == [(2,), (2,), (1,)]
    assert hourly.main(["--once"]) == 0
    assert [r[:8] for r in mart(env)] == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0),
        ("enwiki", H1, 3, 2, 1, 0, 2, 530),
    ]


def test_commit_writes_metrics_and_replay_rows_stay_out_of_max_produced(env):
    land(env, F1)
    land(env, F2, replay=1, produced=9_999_999_999_999)
    rows = env.conn.execute(
        "select name, value from ops.metric where labels->>'stream' = 'rc.clean'"
        " and labels->>'consumer' = 'lander' order by name, value"
    ).fetchall()
    assert rows == [
        ("clean_rows", 3.0),
        ("clean_rows", 5.0),
        ("max_produced_at_ms", 0.0),
        ("max_produced_at_ms", float((H1 + 52) * 1000)),
        ("null_user_rows", 0.0),
        ("null_user_rows", 1.0),
    ]
    assert env.conn.execute(
        "select first_offset, last_offset, n_in, n_out, n_dlq from ops.stream_commit"
        " where consumer_id = 'lander' order by first_offset"
    ).fetchall() == [(0, 4, 5, 5, 0), (5, 7, 3, 3, 0)]


def test_a_stale_writer_is_fenced_and_leaves_no_manifest_rows(env, monkeypatch):
    publish(env.stream, "rc.clean", F1)
    real = landing.write_files

    def rival_commits_first(*args, **kwargs):
        env.conn.execute(
            "insert into ops.stream_commit values ('lander', 'rc.clean', 1, 4, 4, 4, 0, now())"
        )
        return real(*args, **kwargs)

    monkeypatch.setattr(landing, "write_files", rival_commits_first)
    assert lander.run(env.ctx, env.stream, env.conn, stop_after=4) == 4
    assert env.conn.execute("select count(*) from ops.landing_file").fetchone()[0] == 0
    assert env.conn.execute("select count(*) from ops.metric").fetchone()[0] == 0


def test_advisory_lock_is_per_consumer_and_stream(env, monkeypatch, tmp_path):
    with psycopg.connect(env.dsn, autocommit=True) as other:
        assert lander.lock(other, "rc.clean")
        assert not lander.lock(env.conn, "rc.clean")
        assert lander.lock(env.conn, "rc.v2.clean")
        for k, v in {
            "DCG_EDITOR_SALT": SALT,
            "RABBITMQ_URL": "amqp://nobody@127.0.0.1:1/%2F",
            "REGISTRY_URL": "http://127.0.0.1:1",
            "SCHEMA_CACHE_DIR": str(tmp_path),
            "CONTRACTS_DIR": str(ROOT / "contracts"),
            "LANDER_STREAM": "rc.clean",
            "LANDING_DIR": str(tmp_path),
        }.items():
            monkeypatch.setenv(k, v)
        assert lander.main([]) == 4


def test_rebuild_deletes_a_wiki_that_vanished_from_the_hour(env):
    land(env, F1)
    assert hourly.main(["--once"]) == 0
    env.conn.execute(
        "insert into mart.wiki_hourly (wiki, hour, events, edits, new_pages, bot_events,"
        " distinct_editors, bytes_delta, final)"
        " values ('zzwiki', to_timestamp(%s), 1, 1, 0, 0, 1, 0, false)",
        (H1,),
    )
    assert hourly.main(["--once"]) == 0
    assert len(mart(env)) == 3
    assert (
        hourly.main(
            ["--once", "--rebuild", "--from-hour", "2026-12-14T01", "--to-hour", "2026-12-14T01"]
        )
        == 0
    )
    assert [r[0] for r in mart(env)] == ["dewiki", "enwiki"]


def test_one_skewed_event_cannot_close_an_hour_early(env):
    land(env, F1)
    skew = [(rec("e10", "enwiki", "edit", "zed", H3 + 7200), 120)]
    land(env, skew, produced=(H1 + 60) * 1000)
    assert hourly.main(["--once"]) == 0
    assert {r[8] for r in mart(env)} == {False}

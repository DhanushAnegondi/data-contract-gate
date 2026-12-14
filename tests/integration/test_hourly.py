import dataclasses
import os
import threading
import uuid
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from psycopg import sql
from tests.fakes import FakeStream
from tests.spark.dataset import CACHE, F1, F2, F3, F4, H1, H2, H3, READER, SALT, publish, rec

from wikistream import hourly, lander, landing
from wikistream.rmq import Delivery

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
ADMIN = os.environ.get("PG_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg")
MIGRATIONS = [
    (ROOT / "sql/migrations" / name).read_text()
    for name in ("0002_ops.sql", "0003_mart.sql", "0004_sparse_offsets.sql")
]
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
        c.execute("create schema ops; create schema mart")
        for migration in MIGRATIONS:
            c.execute(migration)
    monkeypatch.setenv("PG_DSN", dsn)
    monkeypatch.setenv("LANDING_DIR", str(tmp_path / "land"))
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


def test_a_reader_with_another_landing_dir_finds_the_files_the_lander_wrote(env, monkeypatch):
    land(env, F1)
    paths = [p for (p,) in env.conn.execute("select path from ops.landing_file order by file_id")]
    assert len(paths) == 1
    assert not any(Path(p).is_absolute() for p in paths)
    moved = env.root.parent / "mounted-elsewhere"
    env.root.rename(moved)
    monkeypatch.setenv("LANDING_DIR", str(moved))
    assert all((moved / p).is_file() for p in paths)
    assert hourly.main(["--once"]) == 0
    assert [r[:8] for r in mart(env)] == [
        ("dewiki", H1, 2, 1, 0, 1, 1, 0),
        ("enwiki", H1, 3, 2, 1, 0, 2, 530),
    ]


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
    listed = {env.root / p for (p,) in env.conn.execute("select path from ops.landing_file")}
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


@pytest.mark.parametrize(("first", "last"), [(1, 4), (-5, 0)])
def test_a_stale_writer_is_fenced_and_leaves_no_manifest_rows(env, monkeypatch, first, last):
    publish(env.stream, "rc.clean", F1)
    real = landing.write_files

    def rival_commits_first(*args, **kwargs):
        env.conn.execute(
            "insert into ops.stream_commit values ('lander', 'rc.clean', %s, %s, 1, 1, 0, now())",
            (first, last),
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


class SparseStream(FakeStream):
    ids = [0, 1, 2, 4, 5, 7, 8, 9]

    def consume(self, stream, offset, prefetch, idle_s):
        for i, (body, headers) in enumerate(self.logs[stream]):
            if self.ids[i] >= offset:
                yield Delivery(self.ids[i], body, dict(headers), self.ids[i] + 1)
        while True:
            yield None


class QosStream(FakeStream):
    acked_to = 0

    def consume(self, stream, offset, prefetch, idle_s):
        sent, ticks = offset, 0
        while True:
            if sent < self.tail_offset(stream) and sent - self.acked_to < prefetch:
                yield self._at(stream, sent)
                sent += 1
            else:
                ticks += 1
                assert ticks < 1000, (
                    f"stalled with {sent - self.acked_to} unacked, prefetch {prefetch}"
                )
                yield None

    def ack(self, tag):
        self.acked_to = tag


def test_sparse_stream_offsets_are_committed_as_delivered(env):
    stream = SparseStream()
    publish(stream, "rc.clean", F1)
    assert lander.run(env.ctx, stream, env.conn, stop_after=5) == 0
    publish(stream, "rc.clean", F2)
    assert lander.run(env.ctx, stream, env.conn, stop_after=9) == 0
    assert env.conn.execute(
        "select first_offset, last_offset, n_in, n_out from ops.stream_commit order by first_offset"
    ).fetchall() == [(0, 5, 5, 5), (7, 9, 3, 3)]


def test_the_lander_flushes_before_its_own_prefetch_can_stall_it(env):
    stream = QosStream()
    items = [(rec(f"p{i}", "enwiki", "edit", "u", H1 + i % 3000), 1000 + i) for i in range(3000)]
    publish(stream, "rc.clean", items)
    big = dataclasses.replace(env.ctx, flush_max=3000)
    assert lander.run(big, stream, env.conn, stop_after=2999) == 0
    assert env.conn.execute("select sum(rows) from ops.landing_file").fetchone()[0] == 3000


def test_hourly_waits_for_an_in_flight_manifest_commit(env):
    file = landing.LandedFile(
        env.root / "p.parquet",
        10,
        10,
        datetime(2026, 12, 14, 1, tzinfo=UTC),
        1,
        H1 * 1000,
        H1 * 1000,
    )
    flush = lander.Flush(10, 10, 1, 1, [file], [{"editor_key": None}], 0)
    seen = []
    with (
        psycopg.connect(env.dsn, autocommit=True) as a,
        psycopg.connect(env.dsn, autocommit=True) as b,
    ):
        with a.transaction():
            assert lander.commit(a, env.ctx, flush)
            reader = threading.Thread(target=lambda: seen.append(hourly.manifest_state(b)))
            reader.start()
            reader.join(0.5)
            assert reader.is_alive()
        reader.join(5)
    assert seen[0][0] == 1


def test_a_rebuild_of_an_hour_with_no_manifest_rows_keeps_the_mart_rows(env):
    land(env, F1)
    assert hourly.main(["--once"]) == 0
    env.conn.execute("delete from ops.landing_file")
    assert (
        hourly.main(
            ["--once", "--rebuild", "--from-hour", "2026-12-14T01", "--to-hour", "2026-12-14T01"]
        )
        == 0
    )
    assert len(mart(env)) == 2


def test_a_replay_file_with_an_old_produced_time_does_not_lower_the_watermark(env):
    land(env, F1)
    before = hourly.manifest_state(env.conn)[1]
    land(env, F2, replay=1, produced=1000)
    assert hourly.manifest_state(env.conn)[1] == before

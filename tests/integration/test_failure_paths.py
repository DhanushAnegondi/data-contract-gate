import json
import queue
import re
import subprocess
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace

import psycopg
import pytest
from tests.fakes import webhook
from tests.integration import test_validator_flow as flow
from tests.integration.test_validator_flow import (
    ADMIN,
    AMQP,
    ROOT,
    P,
    fixture_lines,
    produce,
    read,
    scalar,
    slice_lines,
    validate,
)

from wikistream import lander, ledger, producer, reconcile, replay, validator, wire
from wikistream.rmq import BrokerUnavailable, PublishNotConfirmed, Stream

pytestmark = pytest.mark.integration
env = flow.env
MIGRATION = ROOT / "sql/migrations/0005_commit_bounds.sql"


def db_of(env):
    return env.dsn.rsplit("/", 1)[1]


def no_sleep(monkeypatch):
    monkeypatch.setattr(validator.time, "sleep", lambda s: None)


def test_publish_to_a_missing_stream_raises_instead_of_a_silent_ack(env):
    s = Stream(AMQP)
    try:
        with pytest.raises(PublishNotConfirmed):
            s.publish_batch(f"{env.raw}-missing", [(b"x", {})])
    finally:
        s.close()


def test_a_returned_batch_leaves_the_stream_clean_for_the_next_publish(env):
    s = Stream(AMQP)
    try:
        for _ in range(5):
            with pytest.raises(PublishNotConfirmed):
                s.publish_batch(f"{env.raw}-missing", [(b"x", {})] * 500)
            s.publish_batch(env.raw, [(b"y", {})] * 3)
        assert s.tail_offset(env.raw) == 15
    finally:
        s.close()


def test_exists_on_a_closed_connection_raises_broker_unavailable(env):
    s = Stream(AMQP)
    s._conn.close()
    with pytest.raises(BrokerUnavailable):
        s.exists(env.raw)


def test_validator_exits_2_before_consuming_when_an_output_stream_is_missing(env, monkeypatch):
    env.stream._conn.channel().queue_delete(env.dlq)

    def run(*args, **kwargs):
        raise AssertionError("consumed rc.raw with rc.dlq missing")

    monkeypatch.setattr(validator, "run", run)
    assert validator.main(["--contract", str(env.dir)]) == 2


def test_a_connection_drop_while_waiting_for_confirms_raises_broker_unavailable_at_once(env):
    s = Stream(AMQP)
    s._on_confirm = lambda frame: None
    threading.Timer(0.5, s._conn.close).start()
    started = time.monotonic()
    with pytest.raises(BrokerUnavailable):
        s.publish_batch(env.raw, [(b"x", {})])
    assert time.monotonic() - started < 3


def test_validator_main_retries_publish_not_confirmed_as_transient(env, monkeypatch):
    calls = []

    def run(ctx, stream, conn, stop_after=None):
        calls.append(1)
        if len(calls) == 1:
            raise PublishNotConfirmed("nack")
        return validator.FENCED

    monkeypatch.setattr(validator, "run", run)
    no_sleep(monkeypatch)
    assert validator.main(["--contract", str(env.dir)]) == validator.FENCED
    assert len(calls) == 2


def fence_race(dsn, commit, first, stale):
    out = {}
    with (
        psycopg.connect(dsn, autocommit=True) as a,
        psycopg.connect(dsn, autocommit=True) as b,
    ):
        with a.transaction():
            assert commit(a, *first) is True
            t = threading.Thread(target=lambda: out.update(b=commit(b, *stale)))
            t.start()
            t.join(1.0)
        t.join(5)
    return out


def test_two_writers_with_overlapping_ranges_commit_only_the_first(env):
    def commit(conn, first, last):
        with conn.transaction():
            return ledger.insert_commit(
                conn, "validator", env.raw, first, last, n_in=6, n_out=6, n_dlq=0
            )

    assert fence_race(env.dsn, commit, (0, 5), (3, 8)) == {"b": False}
    assert scalar(env, "select count(*) from ops.stream_commit") == 1


def test_two_landers_with_overlapping_ranges_commit_only_the_first(env, tmp_path):
    ctx = lander.Context("rc.clean", None, None, tmp_path, b"x" * 16)

    def commit(conn, first, last):
        return lander.commit(
            conn, ctx, lander.Flush(first, last, 6, 1, [], [{"editor_key": None}] * 6, 0)
        )

    assert fence_race(env.dsn, commit, (0, 5), (3, 8)) == {"b": False}
    assert scalar(env, "select count(*) from ops.stream_commit") == 1


def advisory_pids(dsn):
    with psycopg.connect(ADMIN, autocommit=True) as c:
        return [
            r[0]
            for r in c.execute(
                "select l.pid from pg_locks l join pg_database d on d.oid = l.database"
                " where l.locktype = 'advisory' and l.granted and d.datname = %s",
                (dsn.rsplit("/", 1)[1],),
            )
        ]


def locks_seen_across_a_postgres_restart(dsn, monkeypatch, service, argv):
    seen = []

    def run(ctx, stream, conn, stop_after=None):
        held = advisory_pids(dsn)
        seen.append(len(held))
        if len(seen) == 1:
            with psycopg.connect(ADMIN, autocommit=True) as c:
                c.execute("select pg_terminate_backend(%s)", (held[0],))
            raise psycopg.OperationalError("postgres restarted")
        return service.FENCED

    monkeypatch.setattr(service, "run", run)
    monkeypatch.setattr(service.time, "sleep", lambda s: None)
    assert service.main(argv) == service.FENCED
    return seen


def test_the_validator_takes_its_session_lock_again_after_its_connection_dies(env, monkeypatch):
    seen = locks_seen_across_a_postgres_restart(
        env.dsn, monkeypatch, validator, ["--contract", str(env.dir)]
    )
    assert seen == [1, 1]


def test_the_lander_takes_its_session_lock_again_after_its_connection_dies(
    env, monkeypatch, tmp_path
):
    monkeypatch.setenv("DCG_EDITOR_SALT", "x" * 16)
    monkeypatch.setenv("LANDER_STREAM", "rc.clean")
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    assert locks_seen_across_a_postgres_restart(env.dsn, monkeypatch, lander, []) == [1, 1]


class _Stop(Exception): ...


def halt_and_poll(env, monkeypatch, polls, after_first_sleep=None):
    event = json.loads(fixture_lines(1)[0])
    produce(env, [json.dumps(event | {"timestamp": event["timestamp"] * 1000})] * 500)
    slept = []

    def sleep(s):
        slept.append(s)
        if len(slept) == 1 and after_first_sleep:
            after_first_sleep()
        if len(slept) == polls:
            raise _Stop

    clock = SimpleNamespace(sleep=sleep, monotonic=time.monotonic, time=time.time)
    monkeypatch.setattr(validator, "time", clock)
    with pytest.raises(_Stop):
        validator.main(["--contract", str(env.dir)])
    return slept


def test_a_halt_page_the_webhook_failed_arrives_on_the_next_poll(env, monkeypatch):
    with webhook([500]) as (url, got):
        monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
        assert halt_and_poll(env, monkeypatch, 2) == [30, 30]
    page = ("halt:wiki-recentchange:1", "page", "maxViolationRate")
    assert [(status, key, a["severity"], a["check_id"]) for status, key, a in got] == [
        (500, *page),
        (204, *page),
    ]
    assert scalar(env, "select count(*) from ops.alert where severity = 'page'") == 1


def test_a_halt_page_is_sent_again_while_the_broker_is_down(env, monkeypatch):
    def broker_down(url):
        raise BrokerUnavailable("broker down")

    with webhook([500]) as (url, got):
        monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
        down = lambda: monkeypatch.setattr(validator, "Stream", broker_down)  # noqa: E731
        assert halt_and_poll(env, monkeypatch, 2, after_first_sleep=down) == [30, 30]
    assert [status for status, _, _ in got] == [500, 204]


def test_a_halt_whose_commit_fails_sends_no_page(env, monkeypatch):
    def fail(*args):
        raise psycopg.OperationalError("commit failed")

    monkeypatch.setattr(validator, "alert", fail)
    with webhook() as (url, got):
        monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
        assert halt_and_poll(env, monkeypatch, 2) == [1, 2]
    assert got == []
    assert scalar(env, "select count(*) from ops.halt") == 0


class _Done(Exception): ...


def fake_sse(monkeypatch, conns):
    sent = []

    @contextmanager
    def stream(method, url, headers, timeout):
        sent.append(headers.get("Last-Event-ID"))
        if not conns:
            raise _Done
        script = conns.pop(0)

        def lines():
            for item in script:
                if callable(item):
                    item()
                else:
                    yield item
                    if item.startswith("data:"):
                        yield ""  # a blank line ends an SSE event

        yield SimpleNamespace(iter_lines=lines, raise_for_status=lambda: None)

    monkeypatch.setattr(producer.httpx, "stream", stream)
    monkeypatch.setenv("WIKI_SSE_URL", "http://sse.invalid/v2/stream/recentchange")
    monkeypatch.setenv("WIKI_UA", "dcg-test")
    monkeypatch.setattr(producer, "BATCH_WAIT_S", 60)
    return sent


def ids(lines):
    return [json.loads(x)["meta"]["id"] for x in lines]


def test_producer_keeps_last_event_id_across_reconnects_and_flushes_on_a_clean_close(
    env, monkeypatch
):
    lines = fixture_lines(3)
    sent = fake_sse(
        monkeypatch,
        [["id: A", "data: " + lines[0]], ["data: " + lines[1]], ["id: C", "data: " + lines[2]]],
    )
    with pytest.raises(_Done):
        producer.main([])
    assert sent == [None, "A", "A", "C"]
    assert [d.headers["event_id"] for d in read(env, env.raw)] == ids(lines)


def test_producer_keeps_writing_raw_through_a_postgres_drop_and_saves_later(env, monkeypatch):
    lines = fixture_lines(3)

    def drop():
        with psycopg.connect(ADMIN, autocommit=True) as c:
            c.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity"
                " where datname = %s and pid <> pg_backend_pid()",
                (db_of(env),),
            )

    monkeypatch.setattr(producer, "BATCH_MAX", 2)
    fake_sse(
        monkeypatch,
        [
            ["id: A", "data: {not json", drop, "data: " + lines[0]],
            ["id: C", "data: " + lines[1], "data: " + lines[2]],
        ],
    )
    with pytest.raises(_Done):
        producer.main([])
    assert [d.headers["event_id"] for d in read(env, env.raw)] == ids(lines)
    assert scalar(env, "select count(*) from ops.dlq_index where rule_id = 'P01'") == 1
    assert scalar(env, "select last_event_id from ops.producer_state") == "C"


def outage(monkeypatch, calls):
    def save(conn, dead, last_event_id):
        calls.append(len(dead))
        if len(calls) < 99:
            raise psycopg.OperationalError("down")

    monkeypatch.setattr(producer, "_save", save)
    monkeypatch.setattr(producer, "BATCH_MAX", 1)


def test_postgres_connects_carry_a_5_second_timeout(env, monkeypatch):
    seen = []
    real = psycopg.connect
    monkeypatch.setattr(
        producer.psycopg, "connect", lambda dsn, **kw: seen.append(kw) or real(dsn, **kw)
    )
    fake_sse(monkeypatch, [["id: A"]])
    with pytest.raises(_Done):
        producer.main([])
    assert [kw["connect_timeout"] for kw in seen] == [5]


def test_the_save_retry_obeys_the_state_throttle_during_an_outage(env, monkeypatch):
    calls = []
    outage(monkeypatch, calls)
    monkeypatch.setattr(producer, "STATE_EVERY_S", 3600)
    lines = fixture_lines(2)
    fake_sse(monkeypatch, [["id: A", "data: {bad", "data: " + lines[0], "data: " + lines[1]]])
    with pytest.raises(_Done):
        producer.main([])
    assert len(calls) == 1


def test_unsaved_keeps_the_newest_records_and_warns_with_the_dropped_count(
    env, monkeypatch, capsys
):
    calls = []
    outage(monkeypatch, calls)
    monkeypatch.setattr(producer, "UNSAVED_MAX", 2, raising=False)
    monkeypatch.setattr(producer, "STATE_EVERY_S", 0)
    fake_sse(monkeypatch, [["id: A"] + [f"data: {{bad{i}" for i in range(5)]])
    with pytest.raises(_Done):
        producer.main([])
    out = capsys.readouterr().out
    dropped = [int(m) for m in re.findall(r"WARN dropped (\d+) unsaved", out)]
    assert max(calls) == 2 and sum(dropped) == 3


def slow_first_delivery(monkeypatch, s, delay_s):
    real = s._open

    def _open(stream, offset, prefetch):
        ch, inbox = real(stream, offset, prefetch)
        slow = queue.Queue()

        def pump():
            time.sleep(delay_s)
            while True:
                slow.put(inbox.get())

        threading.Thread(target=pump, daemon=True).start()
        return ch, slow

    monkeypatch.setattr(s, "_open", _open)


def test_tail_offset_and_offset_at_wait_out_a_slow_first_delivery(env, monkeypatch):
    env.stream.publish_batch(env.raw, [(b"x", {}) for _ in range(3)])
    s = Stream(AMQP)
    slow_first_delivery(monkeypatch, s, 0.6)
    try:
        assert s.tail_offset(env.raw) == 3
        assert s.offset_at(env.raw, 0) == 0
    finally:
        s.close()


def test_reconcile_exits_1_on_overlapping_commit_rows(env, capsys):
    produce(env, fixture_lines(10))
    assert validate(env, 9) == 0
    with psycopg.connect(env.dsn, autocommit=True) as c:
        c.execute("delete from ops.stream_commit")
        c.execute(
            "insert into ops.stream_commit"
            " (consumer_id, stream, first_offset, last_offset, n_in, n_out, n_dlq)"
            " values ('validator', %(s)s, 0, 6, 5, 5, 0), ('validator', %(s)s, 4, 9, 5, 5, 0)",
            {"s": env.raw},
        )
    assert reconcile.main(["--from", "0", "--to", "10"]) == 1
    assert "overlap [(0, 6, 4, 9)]" in capsys.readouterr().out


def test_discard_takes_producer_and_translator_rules(env):
    with psycopg.connect(env.dsn, autocommit=True) as c:
        c.execute(
            "insert into ops.dlq_index"
            " (dlq_key, stage, input_stream, rule_id, schema_id, failed_at)"
            " values ('producer:sse:x', 'producer', 'sse', 'P01', 1, now()),"
            " ('translator:rc.clean:7', 'translator', 'rc.clean', 'T01', 1, now())"
        )
    for rule in ("P01", "T01"):
        args = ["--contract", str(env.dir), "--rule", rule, "--discard", "--note", "junk"]
        assert replay.main(args) == 0
    assert scalar(env, "select string_agg(triage, ',') from ops.dlq_index") == "discarded,discarded"


def test_a_replayed_record_carries_event_id_when_its_raw_header_lacked_it(env):
    lines = slice_lines()
    raw, _ = producer.encode_events(lines, env.schema_id, wire.parse(env.schema), P)
    body, headers = raw[10]
    env.stream.publish_batch(
        env.raw, [(body, {k: v for k, v in headers.items() if k != "event_id"})]
    )
    assert validate(env, 0) == 0
    args = ["--contract", str(env.dir), "--rule", "R006", "--fix", "ts_ms_to_s"]
    assert replay.main(args) == 0
    assert [d.headers.get("event_id") for d in read(env, env.clean)] == ids(lines[10:])


def test_replay_exits_3_when_postgres_is_unreachable(env, monkeypatch):
    monkeypatch.setenv("PG_DSN", "postgresql://x:y@127.0.0.1:1/none?connect_timeout=2")
    assert replay.main(["--contract", str(env.dir), "--rule", "R006"]) == 3


BAD_ROWS = [(5, 4, 1, 1, 0), (0, 4, 0, 0, 0), (0, 4, 1, -1, 2), (0, 4, 1, 2, -1), (0, 4, 6, 6, 0)]


@pytest.mark.parametrize("row", BAD_ROWS)
def test_migration_0005_rejects_a_commit_row_outside_its_bounds(env, row):
    with (
        psycopg.connect(env.dsn, autocommit=True) as c,
        pytest.raises(psycopg.errors.CheckViolation),
    ):
        c.execute(
            "insert into ops.stream_commit"
            " (consumer_id, stream, first_offset, last_offset, n_in, n_out, n_dlq)"
            " values ('validator', 'rc.raw', %s, %s, %s, %s, %s)",
            row,
        )


def test_migration_0005_indexes_the_fence_and_dcg_app_cannot_delete_from_ops(env):
    with psycopg.connect(env.dsn, autocommit=True) as c:
        assert (
            c.execute(
                "select count(*) from pg_indexes where schemaname = 'ops'"
                " and indexdef like '%(consumer_id, stream, last_offset DESC)'"
            ).fetchone()[0]
            == 1
        )
        c.execute("set role dcg_app")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("delete from ops.stream_commit")


def test_migration_0005_runs_twice(env):
    assert MIGRATION.exists()
    for _ in range(2):
        ran = subprocess.run(
            ["docker", "exec", "-i", "dcg-postgres", "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1"]
            + ["-U", "dcg_admin", "-d", db_of(env), "-f", "-"],
            input=MIGRATION.read_text(),
            capture_output=True,
            text=True,
        )
        assert ran.returncode == 0, ran.stderr

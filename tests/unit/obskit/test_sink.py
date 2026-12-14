import json
import logging
import socket
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from obskit import Alert, Result, alert, record, resolve


def make_alert(key="k1", severity="page"):
    return Alert("freshness", "rc.clean", severity, "platform-obs", "rc.clean is 600 s old", key)


def test_record_writes_one_metric_row_per_result(pg):
    record(
        pg,
        [
            Result("freshness", "rc.clean", 600.0, 300.0, False),
            Result("null_rate", "user", 0.5, 1.0, True),
        ],
    )
    rows = pg.execute(
        "select name, labels->>'subject', labels->>'ok', value from ops.metric order by name"
    ).fetchall()
    assert rows == [("freshness", "rc.clean", "false", 600.0), ("null_rate", "user", "true", 0.5)]


def test_record_of_nothing_writes_nothing(pg):
    record(pg, [])
    assert pg.execute("select count(*) from ops.metric").fetchone() == (0,)


def test_record_keeps_an_infinite_value(pg):
    record(pg, [Result("freshness", "rc.clean", float("inf"), 300.0, False)])
    assert pg.execute("select value from ops.metric").fetchone() == (float("inf"),)


def test_alert_inserts_a_row_and_returns_true(pg):
    assert alert(pg, make_alert()) is True
    row = pg.execute(
        "select source, check_id, severity, subject, owner, message, dedup_key from ops.alert"
    ).fetchone()
    assert row == (
        "obskit",
        "freshness",
        "page",
        "rc.clean",
        "platform-obs",
        "rc.clean is 600 s old",
        "k1",
    )


def test_same_dedup_key_twice_is_one_row_and_returns_false(pg):
    assert alert(pg, make_alert("k1")) is True
    assert alert(pg, make_alert("k1")) is False
    assert pg.execute("select count(*) from ops.alert").fetchone() == (1,)


def test_a_new_dedup_key_is_a_new_alert(pg):
    alert(pg, make_alert("k1"))
    assert alert(pg, make_alert("k2")) is True
    assert pg.execute("select count(*) from ops.alert").fetchone() == (2,)


def test_new_alert_is_logged_as_one_json_line(pg, caplog):
    with caplog.at_level(logging.INFO, logger="obskit"):
        alert(pg, make_alert("k1"))
    events = [json.loads(r.getMessage()) for r in caplog.records if r.name == "obskit"]
    assert [(e["event"], e["dedup_key"], e["severity"]) for e in events] == [
        ("alert", "k1", "page")
    ]


class _Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.bodies.append(json.loads(body))
        self.server.idempotency_keys.append(self.headers["Idempotency-Key"])
        self.send_response(self.server.status)
        self.end_headers()

    def log_message(self, *args):
        pass


@pytest.fixture
def hook():
    srv = HTTPServer(("127.0.0.1", 0), _Hook)
    srv.bodies, srv.idempotency_keys, srv.status = [], [], 200
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv
    srv.shutdown()
    srv.server_close()


def url(srv):
    return f"http://127.0.0.1:{srv.server_port}/hook"


def test_webhook_gets_the_alert_once_across_a_repeat(pg, hook):
    alert(pg, make_alert("k1"), url(hook))
    alert(pg, make_alert("k1"), url(hook))
    assert [b["dedup_key"] for b in hook.bodies] == ["k1"]
    assert hook.bodies[0]["check_id"] == "freshness"


def test_without_a_webhook_the_alert_is_still_stored(pg):
    assert alert(pg, make_alert(), None) is True


def test_webhook_answering_500_does_not_break_the_caller(pg, hook, caplog):
    hook.status = 500
    with caplog.at_level(logging.WARNING, logger="obskit"):
        assert alert(pg, make_alert(), url(hook)) is True
    assert pg.execute("select count(*) from ops.alert").fetchone() == (1,)
    assert "webhook" in caplog.text and "/hook" not in caplog.text


def test_unreachable_webhook_does_not_break_the_caller(pg):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        dead = f"http://127.0.0.1:{s.getsockname()[1]}/"
    assert alert(pg, make_alert(), dead) is True


def test_non_http_webhook_is_refused_without_raising(pg):
    assert alert(pg, make_alert(), "file:///etc/passwd") is True


def test_webhook_carries_the_dedup_key_as_idempotency_key(pg, hook):
    alert(pg, make_alert("incident-1"), url(hook))
    assert hook.idempotency_keys == ["incident-1"]


def test_alert_leaves_the_commit_to_the_caller(pg_tx):
    alert(pg_tx, make_alert())
    pg_tx.rollback()
    assert pg_tx.execute("select count(*) from ops.alert").fetchone() == (0,)


def test_resolve_frees_the_key_and_keeps_the_history(pg):
    alert(pg, make_alert("k1"))
    assert resolve(pg, "k1") is True
    assert alert(pg, make_alert("k1")) is True
    assert pg.execute("select count(*) from ops.alert").fetchone() == (2,)
    keys = pg.execute("select dedup_key from ops.alert order by alert_id").fetchall()
    assert keys[0][0].startswith("k1#closed-") and keys[1][0] == "k1"


def test_resolve_of_an_unknown_or_already_closed_key_is_false(pg):
    assert resolve(pg, "nope") is False
    alert(pg, make_alert("k1"))
    resolve(pg, "k1")
    assert resolve(pg, "k1") is False

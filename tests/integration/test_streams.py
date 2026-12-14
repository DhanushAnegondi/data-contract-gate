import os
import uuid

import pytest

from wikistream.__main__ import main
from wikistream.rmq import Stream

pytestmark = pytest.mark.integration
AMQP = os.environ.get("RABBITMQ_URL", "amqp://dcg:dcg_dev_rabbit@127.0.0.1:5672/%2F")


def test_streams_declares_every_stream_and_a_second_run_changes_nothing(monkeypatch):
    prefix = f"t-{uuid.uuid4().hex[:8]}-"
    monkeypatch.setenv("RABBITMQ_URL", AMQP)
    assert main(["streams", "--prefix", prefix]) == 0
    assert main(["streams", "--prefix", prefix]) == 0
    s = Stream(AMQP)
    try:
        names = [prefix + n for n in ("rc.raw", "rc.clean", "rc.dlq", "rc.v2.clean")]
        assert [s.exists(n) for n in names] == [True, True, True, True]
        ch = s._conn.channel()
        for n in names:
            ch.queue_delete(n)
    finally:
        s.close()


def test_streams_exits_3_when_a_stream_exists_with_other_retention(monkeypatch, capsys):
    prefix = f"t-{uuid.uuid4().hex[:8]}-"
    monkeypatch.setenv("RABBITMQ_URL", AMQP)
    s = Stream(AMQP)
    try:
        s.declare(prefix + "rc.raw", "1D", 1_000_000)
        assert main(["streams", "--prefix", prefix]) == 3
        assert f"{prefix}rc.raw" in capsys.readouterr().out
        ch = s._conn.channel()
        for n in ("rc.raw", "rc.clean", "rc.dlq", "rc.v2.clean"):
            ch.queue_delete(prefix + n)
    finally:
        s.close()

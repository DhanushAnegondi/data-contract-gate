import json
import subprocess
from pathlib import Path

import httpx
import pika
import pytest

ROOT = Path(__file__).resolve().parents[2]
SUBJECT = "dcg-volume-probe"
STREAM = "dcg.volume.probe"
SCHEMA = json.dumps({"type": "record", "name": "Probe", "fields": [{"name": "a", "type": "int"}]})
REGISTRY = "http://localhost:8080/apis/ccompat/v7"
AMQP = pika.URLParameters("amqp://dcg:dcg_dev_rabbit@localhost:5672/%2F")
CT = {"Content-Type": "application/vnd.schemaregistry.v1+json"}

pytestmark = pytest.mark.integration


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def pg(sql):
    out = subprocess.run(
        [
            "docker",
            "exec",
            "dcg-postgres",
            "psql",
            "-X",
            "-tA",
            "-U",
            "dcg_admin",
            "-d",
            "dcg",
            "-c",
            sql,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return out.stdout.strip()


def seed():
    pg("create table if not exists public.volume_probe (v text primary key)")
    pg("insert into public.volume_probe values ('kept') on conflict do nothing")
    conn = pika.BlockingConnection(AMQP)
    ch = conn.channel()
    ch.queue_declare(STREAM, durable=True, arguments={"x-queue-type": "stream"})
    ch.confirm_delivery()
    ch.basic_publish("", STREAM, b"kept")
    conn.close()
    r = httpx.post(f"{REGISTRY}/subjects/{SUBJECT}/versions", json={"schema": SCHEMA}, headers=CT)
    r.raise_for_status()


def read_back():
    conn = pika.BlockingConnection(AMQP)
    ch = conn.channel()
    ch.basic_qos(prefetch_count=10)
    got = next(ch.consume(STREAM, arguments={"x-stream-offset": "first"}, inactivity_timeout=10))
    conn.close()
    subjects = httpx.get(f"{REGISTRY}/subjects").json()
    return pg("select v from public.volume_probe"), got[2], subjects


@pytest.fixture(autouse=True)
def probes_cleaned_up():
    compose("up", "-d", "--wait")
    yield
    pg("drop table if exists public.volume_probe")
    conn = pika.BlockingConnection(AMQP)
    conn.channel().queue_delete(STREAM)
    conn.close()
    httpx.delete(f"{REGISTRY}/subjects/{SUBJECT}")
    httpx.delete(f"{REGISTRY}/subjects/{SUBJECT}", params={"permanent": "true"})


def test_stream_subject_and_table_survive_compose_restart():
    seed()
    compose("restart")
    compose("up", "-d", "--wait")
    row, body, subjects = read_back()
    assert (row, body, SUBJECT in subjects) == ("kept", b"kept", True)


def test_stream_subject_and_table_survive_container_recreate():
    seed()
    compose("down")
    compose("up", "-d", "--wait")
    row, body, subjects = read_back()
    assert (row, body, SUBJECT in subjects) == ("kept", b"kept", True)

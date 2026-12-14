import os
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

ADMIN_DSN = os.environ.get(
    "DCG_TEST_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg"
)

OPS_DDL = """
create schema ops;
create table ops.alert (
  alert_id bigint generated always as identity primary key, at timestamptz not null,
  source text not null, check_id text not null,
  severity text not null check (severity in ('info', 'warn', 'page')), subject text not null,
  owner text not null, message text not null, dedup_key text not null unique);
create table ops.metric (
  at timestamptz not null, name text not null, labels jsonb not null,
  value double precision not null);
"""


@pytest.fixture
def pg():
    try:
        admin = psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("dcg-postgres is not reachable")
    name = f"m15_{uuid4().hex[:10]}"
    admin.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    conn = psycopg.connect(ADMIN_DSN.rsplit("/", 1)[0] + "/" + name, autocommit=True)
    conn.execute(OPS_DDL)
    try:
        yield conn
    finally:
        conn.close()
        admin.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))
        admin.close()

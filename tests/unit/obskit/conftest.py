import os
from importlib.resources import files
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

ADMIN_DSN = os.environ.get(
    "DCG_TEST_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg"
)

OPS_DDL = (files("obskit") / "schema.sql").read_text()


@pytest.fixture
def scratch_dsn():
    try:
        admin = psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("dcg-postgres is not reachable")
    name = f"m15_{uuid4().hex[:10]}"
    admin.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    dsn = ADMIN_DSN.rsplit("/", 1)[0] + "/" + name
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(OPS_DDL)
    try:
        yield dsn
    finally:
        admin.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))
        admin.close()


@pytest.fixture
def pg(scratch_dsn):
    with psycopg.connect(scratch_dsn, autocommit=True) as conn:
        yield conn


@pytest.fixture
def pg_tx(scratch_dsn):
    with psycopg.connect(scratch_dsn) as conn:
        yield conn

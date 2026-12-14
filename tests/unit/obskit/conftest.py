import psycopg
import pytest
from tests.scratch_db import migrated_database


@pytest.fixture
def scratch_dsn():
    with migrated_database() as dsn:
        yield dsn


@pytest.fixture
def pg(scratch_dsn):
    with psycopg.connect(scratch_dsn, autocommit=True) as conn:
        yield conn


@pytest.fixture
def pg_tx(scratch_dsn):
    with psycopg.connect(scratch_dsn) as conn:
        yield conn

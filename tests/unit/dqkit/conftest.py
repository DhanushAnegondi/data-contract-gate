import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from tests.scratch_db import migrated_database

SEARCH_PATH = "ops,mart"


@pytest.fixture
def dsn():
    with migrated_database() as plain:
        yield make_conninfo(plain, options=f"-c search_path={SEARCH_PATH} -c TimeZone=UTC")


@pytest.fixture
def pg(dsn):
    with psycopg.connect(dsn, autocommit=True) as conn:
        yield conn


@pytest.fixture
def pg_tx(dsn):
    with psycopg.connect(dsn) as conn:
        yield conn

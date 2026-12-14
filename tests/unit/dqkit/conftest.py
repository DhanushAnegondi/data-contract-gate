import os
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

ADMIN_DSN = os.environ.get(
    "DCG_TEST_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg"
)

DDL = (Path(__file__).parent / "ddl.sql").read_text()
DQ_RESULT = (Path(__file__).parents[3] / "src" / "dqkit" / "dq_result.sql").read_text()


def dsn_for(schema):
    return make_conninfo(ADMIN_DSN, options=f"-c search_path={schema} -c TimeZone=UTC")


@pytest.fixture
def schema():
    name = f"m16_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(ADMIN_DSN, autocommit=True) as admin:
        admin.execute(f"create schema {name}")
        with psycopg.connect(dsn_for(name), autocommit=True) as conn:
            conn.execute(DDL)
            conn.execute(DQ_RESULT)
        yield name
        admin.execute(f"drop schema {name} cascade")


@pytest.fixture
def pg(schema):
    with psycopg.connect(dsn_for(schema), autocommit=True) as conn:
        yield conn


@pytest.fixture
def pg_tx(schema):
    with psycopg.connect(dsn_for(schema)) as conn:
        yield conn

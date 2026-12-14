import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

ADMIN_DSN = os.environ.get(
    "DCG_TEST_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg"
)
MIGRATIONS = sorted((Path(__file__).parents[1] / "sql/migrations").glob("*.sql"))


@contextmanager
def migrated_database() -> Iterator[str]:
    name = f"t_{uuid4().hex[:10]}"
    with psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=3) as admin:
        admin.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
        try:
            dsn = make_conninfo(ADMIN_DSN, dbname=name)
            with psycopg.connect(dsn) as conn:
                for migration in MIGRATIONS:
                    conn.execute(migration.read_text())
            yield dsn
        finally:
            admin.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))

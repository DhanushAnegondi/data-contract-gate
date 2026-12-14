import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DB = "migrate_probe"

pytestmark = pytest.mark.integration


def pg(sql, db="postgres"):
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
            db,
            "-c",
            sql,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return out.stdout.strip()


def migrate(migrations: Path):
    env = {**os.environ, "MIGRATIONS_DIR": str(migrations), "MIGRATE_DB": DB}
    return subprocess.run(
        ["bash", "docker/migrate.sh"], cwd=ROOT, env=env, capture_output=True, text=True
    )


@pytest.fixture
def scratch_db():
    pg(f"drop database if exists {DB}")
    pg(f"create database {DB}")
    yield
    pg(f"drop database {DB}")


def write(directory: Path, name: str, sql: str):
    (directory / name).write_text(sql)


def test_each_migration_applies_once_in_name_order_and_a_rerun_applies_none(scratch_db, tmp_path):
    write(tmp_path, "002_second.sql", "insert into t values (2);")
    write(tmp_path, "001_first.sql", "create table t (n int);\ninsert into t values (1);")
    first = migrate(tmp_path)
    again = migrate(tmp_path)
    assert (first.returncode, first.stdout.strip()) == (0, "applied 2")
    assert (again.returncode, again.stdout.strip()) == (0, "applied 0")
    assert pg(
        "select string_agg(name, ',' order by applied_at, name) from public.schema_migrations", DB
    ) == ("001_first.sql,002_second.sql")
    assert pg("select count(*) from t", DB) == "2"


def test_a_new_file_added_later_is_the_only_one_applied(scratch_db, tmp_path):
    write(tmp_path, "001_first.sql", "create table t (n int);")
    migrate(tmp_path)
    write(tmp_path, "002_second.sql", "insert into t values (2);")
    run = migrate(tmp_path)
    assert run.stdout.strip() == "applied 1"
    assert pg("select count(*) from t", DB) == "1"


def test_a_failing_migration_rolls_back_is_not_recorded_and_stops_the_run(scratch_db, tmp_path):
    write(tmp_path, "001_ok.sql", "create table t (n int);")
    write(tmp_path, "002_bad.sql", "insert into t values (1);\nselect 1/0;")
    write(tmp_path, "003_after.sql", "insert into t values (3);")
    run = migrate(tmp_path)
    assert run.returncode != 0
    assert pg("select string_agg(name, ',') from public.schema_migrations", DB) == "001_ok.sql"
    assert pg("select count(*) from t", DB) == "0"


def test_0006_makes_landing_paths_relative_and_a_rerun_changes_nothing(scratch_db, tmp_path):
    pg(
        "create schema ops; create table ops.landing_file (file_id int, path text);"
        " insert into ops.landing_file values"
        " (1, '/data/landing/wiki-recentchange/event_date=2026-12-14/hour=01/a.parquet'),"
        " (2, '/home/u/data/landing/wiki-recentchange/event_date=2026-12-14/hour=02/b.parquet'),"
        " (3, 'wiki-recentchange/event_date=2026-12-14/hour=03/c.parquet'),"
        " (4, '/elsewhere/odd.parquet')",
        DB,
    )
    sql = (ROOT / "sql/migrations/0006_landing_relative.sql").read_text()
    write(tmp_path, "0006_landing_relative.sql", sql)
    assert migrate(tmp_path).stdout.strip() == "applied 1"
    rows = pg("select path from ops.landing_file order by file_id", DB).splitlines()
    assert rows == [
        "wiki-recentchange/event_date=2026-12-14/hour=01/a.parquet",
        "wiki-recentchange/event_date=2026-12-14/hour=02/b.parquet",
        "wiki-recentchange/event_date=2026-12-14/hour=03/c.parquet",
        "/elsewhere/odd.parquet",
    ]
    assert migrate(tmp_path).stdout.strip() == "applied 0"

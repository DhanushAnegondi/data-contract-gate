from uuid import uuid4

import pytest
from conftest import dsn_for

from dqkit import Check, discover, main, run

FILES = {
    "ok.error.sql": "select 1 as k where false",
    "bad.warn.sql": "select 'r' as rule_id, k from (values (1),(2),(3),(4),(5),(6),(7)) as t(k)",
    "broken.error.sql": "select * from no_such_table",
    "pyfail.error.py": "def check(conn):\n    return [{'rule_id': 'x'}]\n",
    "pyboom.warn.py": "def check(conn):\n    raise RuntimeError('boom')\n",
}


def make_dir(tmp_path, files):
    for name, body in files.items():
        (tmp_path / name).write_text(body)
    return tmp_path


def test_discover_takes_severity_and_kind_from_the_file_name(tmp_path):
    make_dir(
        tmp_path,
        {"a.error.sql": "", "b.warn.py": "", "_helper.py": "", "notes.md": "", "c.d.error.sql": ""},
    )
    assert discover(tmp_path) == [
        Check("a", "error", "sql", tmp_path / "a.error.sql"),
        Check("b", "warn", "py", tmp_path / "b.warn.py"),
        Check("c.d", "error", "sql", tmp_path / "c.d.error.sql"),
    ]


@pytest.mark.parametrize(
    "files",
    [{"c.sql": ""}, {"c.fatal.sql": ""}, {"a.error.sql": "", "a.warn.sql": ""}],
)
def test_discover_rejects_a_name_without_severity_and_duplicate_ids(tmp_path, files):
    make_dir(tmp_path, files)
    with pytest.raises(ValueError):
        discover(tmp_path)


def test_run_records_pass_fail_and_error_and_keeps_going_after_a_crash(pg, tmp_path):
    make_dir(tmp_path, FILES)
    run_id = uuid4()
    got = run(pg, discover(tmp_path), run_id)
    assert [(c.id, n) for c, n in got] == [
        ("bad", 7),
        ("broken", -1),
        ("ok", 0),
        ("pyboom", -1),
        ("pyfail", 1),
    ]
    rows = pg.execute(
        "select check_id, status, violations, jsonb_array_length(sample) from dq_result"
        " where run_id = %s order by check_id",
        (run_id,),
    ).fetchall()
    assert rows == [
        ("bad", "fail", 7, 5),
        ("broken", "error", 0, 1),
        ("ok", "pass", 0, None),
        ("pyboom", "error", 0, 1),
        ("pyfail", "fail", 1, 1),
    ]
    boom = pg.execute(
        "select sample -> 0 ->> 'error' from dq_result where run_id = %s and check_id = 'pyboom'",
        (run_id,),
    ).fetchone()[0]
    assert "boom" in boom


def test_a_failed_sql_check_leaves_the_connection_usable(pg, tmp_path):
    make_dir(tmp_path, {"broken.error.sql": FILES["broken.error.sql"]})
    run(pg, discover(tmp_path), uuid4())
    assert pg.execute("select 1").fetchone() == (1,)


@pytest.mark.parametrize(
    ("files", "code"),
    [
        ({"ok.error.sql": FILES["ok.error.sql"]}, 0),
        ({"bad.warn.sql": FILES["bad.warn.sql"]}, 0),
        ({"pyfail.error.py": FILES["pyfail.error.py"]}, 1),
        ({"bad.warn.sql": FILES["bad.warn.sql"], "broken.error.sql": FILES["broken.error.sql"]}, 2),
        ({"pyboom.warn.py": FILES["pyboom.warn.py"]}, 2),
    ],
)
def test_main_exit_code_gates_on_error_severity_violations(
    schema, tmp_path, monkeypatch, files, code
):
    monkeypatch.setenv("PG_DSN", dsn_for(schema))
    monkeypatch.setenv("DQ_SEARCH_PATH", schema)
    monkeypatch.setenv("DQ_CHECKS_DIR", str(make_dir(tmp_path, files)))
    assert main(["run"]) == code


def test_main_only_runs_the_named_check(schema, pg, tmp_path, monkeypatch):
    monkeypatch.setenv("PG_DSN", dsn_for(schema))
    monkeypatch.setenv("DQ_SEARCH_PATH", schema)
    make_dir(tmp_path, FILES)
    assert main(["run", "--checks-dir", str(tmp_path), "--only", "ok"]) == 0
    assert pg.execute("select check_id from dq_result").fetchall() == [("ok",)]


def test_main_exits_2_when_the_database_is_unreachable(tmp_path, monkeypatch):
    monkeypatch.setenv("PG_DSN", "postgresql://nobody@127.0.0.1:1/none")
    make_dir(tmp_path, {"ok.error.sql": FILES["ok.error.sql"]})
    assert main(["run", "--checks-dir", str(tmp_path)]) == 2

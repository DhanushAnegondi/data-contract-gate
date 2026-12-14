import os
import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg import sql
from tests.fakes import FakeStream
from tests.spark.dataset import (
    CACHE,
    DAY,
    F1,
    F2,
    F3,
    F4,
    F5,
    READER,
    ROOT,
    SALT,
    container_path,
    publish,
    run_spark,
)

from wikistream import daily_load, hourly, lander

pytestmark = pytest.mark.integration

ADMIN = os.environ.get("PG_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg")
DESIGN = (ROOT / "docs/design.md").read_text()
DDL = DESIGN[DESIGN.index("```sql", DESIGN.index("## 9.")) + 6 :].split("```")[0]
DAILY = (
    "select wiki, events, edits, new_pages, bot_events, distinct_editors, bytes_delta, revision"
    " from mart.wiki_daily where day = %s order by wiki"
)
VS_HOURLY = (
    "select d.wiki, d.events = h.events, d.edits = h.edits, d.new_pages = h.new_pages,"
    " d.bot_events = h.bot_events, d.bytes_delta = h.bytes_delta,"
    " d.distinct_editors between h.max_d and h.sum_d"
    " from mart.wiki_daily d join (select wiki, sum(events) as events, sum(edits) as edits,"
    " sum(new_pages) as new_pages, sum(bot_events) as bot_events, sum(bytes_delta) as bytes_delta,"
    " max(distinct_editors) as max_d, sum(distinct_editors) as sum_d from mart.wiki_hourly"
    " where hour >= %s::date and hour < %s::date + 1 group by wiki) h on h.wiki = d.wiki"
    " where d.day = %s order by d.wiki"
)


@pytest.fixture
def env(monkeypatch):
    tag = uuid.uuid4().hex[:8]
    db = f"m14_{tag}"
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("create database {}").format(sql.Identifier(db)))
    dsn = ADMIN.rsplit("/", 1)[0] + "/" + db
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(DDL)
    monkeypatch.setenv("PG_DSN", dsn)
    root = ROOT / "data/landing" / f"m14_{tag}"
    ctx = lander.Context("rc.clean", CACHE, READER, root, SALT.encode())
    with psycopg.connect(dsn, autocommit=True) as conn:
        yield SimpleNamespace(conn=conn, stream=FakeStream(), ctx=ctx, root=root)
    shutil.rmtree(root, ignore_errors=True)
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(db)))


def land(env, items):
    publish(env.stream, "rc.clean", items)
    stop = env.stream.tail_offset("rc.clean") - 1
    assert lander.run(env.ctx, env.stream, env.conn, stop_after=stop) == 0


def test_daily_through_spark_equals_the_hand_counts_and_agrees_with_hourly(env):
    for items in (F1, F2, F3, F4):
        land(env, items)
    assert hourly.main(["--once"]) == 0
    listing = env.root / f"{DAY}.list"
    assert daily_load.inputs_main(["--day", DAY, "--out", str(listing)]) == 2

    land(env, F5)
    assert hourly.main(["--once"]) == 0
    assert daily_load.inputs_main(["--day", DAY, "--out", str(listing)]) == 0
    paths = listing.read_text().split()
    assert len(paths) == 5
    day_max = env.conn.execute(
        "select max(file_id) from ops.landing_file where event_hour < '2026-12-15'"
    ).fetchone()[0]
    assert int(Path(f"{listing}.max_file_id").read_text()) == day_max
    listing.write_text("\n".join(container_path(p) for p in paths) + "\n")

    out = env.root / "_daily" / f"day={DAY}" / f"file-{day_max}"
    run_spark(DAY, listing, out)
    load = ["--day", DAY, "--input", str(out), "--max-file-id"]
    assert daily_load.load_main([*load, str(day_max)]) == 0
    assert env.conn.execute(DAILY, (DAY,)).fetchall() == [
        ("dewiki", 3, 2, 0, 1, 2, 5, 1),
        ("enwiki", 5, 4, 1, 0, 3, 570, 1),
    ]
    assert env.conn.execute(VS_HOURLY, (DAY, DAY, DAY)).fetchall() == [
        ("dewiki", True, True, True, True, True, True),
        ("enwiki", True, True, True, True, True, True),
    ]

    before = env.conn.execute("select wiki, xmin::text from mart.wiki_daily order by 1").fetchall()
    assert daily_load.load_main([*load, str(day_max)]) == 0
    assert (
        env.conn.execute("select wiki, xmin::text from mart.wiki_daily order by 1").fetchall()
        == before
    )
    assert daily_load.load_main([*load, str(day_max - 1)]) == 2
    assert (
        env.conn.execute("select wiki, xmin::text from mart.wiki_daily order by 1").fetchall()
        == before
    )


def test_load_restates_changed_values_with_a_revision_and_drops_absent_wikis(env, tmp_path):
    def write(rows):
        out = tmp_path / f"out{len(list(tmp_path.iterdir()))}"
        out.mkdir()
        cols = [
            "wiki",
            "events",
            "edits",
            "new_pages",
            "bot_events",
            "distinct_editors",
            "bytes_delta",
        ]
        pq.write_table(
            pa.Table.from_pylist(
                rows, pa.schema([(c, pa.string() if c == "wiki" else pa.int64()) for c in cols])
            ),
            out / "part-0.parquet",
        )
        return out

    row = {
        "events": 3,
        "edits": 2,
        "new_pages": 1,
        "bot_events": 0,
        "distinct_editors": 2,
        "bytes_delta": 9,
    }
    first = write([{"wiki": "aawiki", **row}, {"wiki": "bbwiki", **row}])
    assert daily_load.load_main(["--day", DAY, "--input", str(first), "--max-file-id", "4"]) == 0
    second = write([{"wiki": "aawiki", **row, "events": 4}])
    assert daily_load.load_main(["--day", DAY, "--input", str(second), "--max-file-id", "6"]) == 0
    assert env.conn.execute(DAILY, (DAY,)).fetchall() == [("aawiki", 4, 2, 1, 0, 2, 9, 2)]
    assert env.conn.execute("select max_file_id from mart.wiki_daily").fetchone() == (6,)

D10 = "2026-12-10"
H0_MS = 1_796_860_800_000


def landing_file(conn, file_id, hour, max_event_ms=0, max_produced_at_ms=0, path=None):
    conn.execute(
        "insert into landing_file (file_id, stream, first_offset, last_offset, event_hour, path,"
        " rows, max_event_ms, max_produced_at_ms) overriding system value"
        " values (%s, 'rc.clean', %s, %s, %s, %s, 1, %s, %s)",
        (
            file_id,
            file_id * 10,
            file_id * 10 + 9,
            hour,
            path or f"/lz/{file_id}.parquet",
            max_event_ms,
            max_produced_at_ms,
        ),
    )


def watermark(conn, value):
    conn.execute("insert into job_watermark (job, value) values ('hourly', %s)", (value,))


def hourly(
    conn, wiki, hour, events, edits, new_pages, bot_events, editors, bytes_delta, final=True
):
    conn.execute(
        "insert into wiki_hourly (wiki, hour, events, edits, new_pages, bot_events,"
        " distinct_editors, bytes_delta, final) values (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (wiki, hour, events, edits, new_pages, bot_events, editors, bytes_delta, final),
    )


def daily(conn, wiki, day, events, edits, new_pages, bot_events, editors, bytes_delta, max_file_id):
    conn.execute(
        "insert into wiki_daily (wiki, day, events, edits, new_pages, bot_events, distinct_editors,"
        " bytes_delta, max_file_id) values (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (wiki, day, events, edits, new_pages, bot_events, editors, bytes_delta, max_file_id),
    )


def commit(conn, consumer, stream, first, last, n=None):
    n = n or last - first + 1
    conn.execute(
        "insert into stream_commit (consumer_id, stream, first_offset, last_offset,"
        " n_in, n_out, n_dlq) values (%s, %s, %s, %s, %s, %s, 0)",
        (consumer, stream, first, last, n, n),
    )


def dlq(conn, key, hours_ago, triage=None):
    conn.execute(
        "insert into dlq_index (dlq_key, stage, input_stream, rule_id, failed_at, triage)"
        " values (%s, 'validator', 'rc.raw', 'R001', now() - make_interval(hours => %s), %s)",
        (key, hours_ago, triage),
    )


def reconciled(conn):
    landing_file(conn, 1, f"{D10} 00:00+00")
    landing_file(conn, 2, f"{D10} 01:00+00")
    watermark(conn, 2)
    hourly(conn, "enwiki", f"{D10} 00:00+00", 4, 3, 1, 1, 3, 40)
    hourly(conn, "enwiki", f"{D10} 01:00+00", 6, 4, 1, 2, 3, 60)
    hourly(conn, "dewiki", f"{D10} 00:00+00", 2, 2, 0, 0, 2, -5)
    daily(conn, "enwiki", D10, 10, 7, 2, 3, 5, 100, 2)
    daily(conn, "dewiki", D10, 2, 2, 0, 0, 2, -5, 2)


def ineligible_days(conn):
    landing_file(conn, 6, "2026-12-08 05:00+00")
    daily(conn, "ptwiki", "2026-12-08", 1, 1, 0, 0, 1, 1, 2)
    daily(conn, "frwiki", "2026-12-09", 99, 99, 0, 0, 9, 9, 5)

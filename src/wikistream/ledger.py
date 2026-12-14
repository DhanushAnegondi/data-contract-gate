import psycopg


def lock(
    dsn: str, consumer: str, stream: str, held: psycopg.Connection | None = None
) -> psycopg.Connection | None:
    if held is not None and not held.closed:
        try:
            held.execute("select 1")
            return held
        except psycopg.OperationalError:
            held.close()  # the server dropped the session and its lock: take it again
    conn = psycopg.connect(dsn, autocommit=True)
    if conn.execute(
        "select pg_try_advisory_lock(hashtext(%s), hashtext(%s))", (consumer, stream)
    ).fetchone()[0]:
        return conn
    conn.close()
    return None


def next_offset(conn: psycopg.Connection, consumer: str, stream: str) -> int:
    return conn.execute(
        "select coalesce(max(last_offset), -1) + 1 from ops.stream_commit"
        " where consumer_id = %s and stream = %s",
        (consumer, stream),
    ).fetchone()[0]


def insert_commit(
    conn: psycopg.Connection,
    consumer: str,
    stream: str,
    first: int,
    last: int,
    *,
    n_in: int,
    n_out: int,
    n_dlq: int,
) -> bool:
    conn.execute(
        "select pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"stream_commit:{consumer}:{stream}",),
    )
    return (
        conn.execute(
            "insert into ops.stream_commit"
            " (consumer_id, stream, first_offset, last_offset, n_in, n_out, n_dlq)"
            " select %(c)s, %(s)s, %(first)s, %(last)s, %(n_in)s, %(n_out)s, %(n_dlq)s"
            " where %(first)s > (select coalesce(max(last_offset), -1)"
            "   from ops.stream_commit where consumer_id = %(c)s and stream = %(s)s)"
            " on conflict do nothing",
            {
                "c": consumer,
                "s": stream,
                "first": first,
                "last": last,
                "n_in": n_in,
                "n_out": n_out,
                "n_dlq": n_dlq,
            },
        ).rowcount
        == 1
    )


def heartbeat(conn: psycopg.Connection, consumer: str, contract: str, major: int) -> None:
    conn.execute(
        "insert into ops.consumer_version (consumer_id, contract, major, last_seen_at)"
        " values (%s, %s, %s, now()) on conflict (consumer_id, contract, major)"
        " do update set last_seen_at = excluded.last_seen_at",
        (consumer, contract, major),
    )

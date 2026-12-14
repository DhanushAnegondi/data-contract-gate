import http.client
import json
import logging
import urllib.request
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Literal

import psycopg
from psycopg.types.json import Jsonb

from obskit.checks import Result

log = logging.getLogger("obskit")

SOURCE = "obskit"
WEBHOOK_TIMEOUT_S = 5
LEVELS = {"info": logging.INFO, "warn": logging.WARNING, "page": logging.ERROR}


@dataclass(frozen=True, slots=True)
class Alert:
    check_id: str
    subject: str
    severity: Literal["info", "warn", "page"]
    owner: str
    message: str
    dedup_key: str


def record(conn: psycopg.Connection, results: Sequence[Result]) -> None:
    rows = [
        (r.check_id, Jsonb({"subject": r.subject, "ok": r.ok, "limit": r.limit}), r.value)
        for r in results
    ]
    with conn.cursor() as cur:
        cur.executemany(
            "insert into ops.metric (at, name, labels, value) values (now(), %s, %s, %s)", rows
        )


def alert(conn: psycopg.Connection, a: Alert, webhook_url: str | None = None) -> bool:
    inserted = conn.execute(
        "insert into ops.alert (at, source, check_id, severity, subject, owner, message, dedup_key)"
        " values (now(), %s, %s, %s, %s, %s, %s, %s)"
        " on conflict (dedup_key) do nothing returning alert_id",
        (
            SOURCE,
            a.check_id,
            a.severity,
            a.subject,
            a.owner,
            a.message,
            a.dedup_key,
        ),
    ).fetchone()
    if inserted is None:
        return False
    log.log(LEVELS[a.severity], json.dumps({"event": "alert", **asdict(a)}))
    if webhook_url:
        notify(webhook_url, a)
    return True


def notify(url: str, a: Alert) -> None:
    if not url.startswith(("http://", "https://")):
        log.warning("webhook not delivered: url must be http or https")
        return
    req = urllib.request.Request(  # noqa: S310
        url,
        data=json.dumps(asdict(a)).encode(),
        headers={"Content-Type": "application/json", "Idempotency-Key": a.dedup_key},
        method="POST",
    )
    try:
        urllib.request.urlopen(req, timeout=WEBHOOK_TIMEOUT_S).close()  # noqa: S310
    except (OSError, http.client.HTTPException) as exc:
        log.warning("webhook not delivered: %s", type(exc).__name__)


def resolve(conn: psycopg.Connection, dedup_key: str) -> bool:
    closed = conn.execute(
        "update ops.alert set dedup_key = dedup_key || '#closed-' || alert_id"
        " where dedup_key = %s returning alert_id",
        (dedup_key,),
    ).fetchone()
    return closed is not None

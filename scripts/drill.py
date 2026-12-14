import argparse
import contextlib
import inspect
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx
import pika
import psycopg
import yaml
from psycopg import sql

from contractgate.check import main as check_main
from contractgate.git import git
from contractgate.register import main as register_main
from contractgate.registry import drop_subject
from wikistream import halt, producer, reconcile, replay, validator, wire
from wikistream.rmq import Stream
from wikistream.schemas import RegistryUnavailable, SchemaCache

ROOT = Path(__file__).resolve().parents[1]
AMQP = os.environ.get("RABBITMQ_URL", "amqp://dcg:dcg_dev_rabbit@127.0.0.1:5672/%2F")
REGISTRY = os.environ.get("REGISTRY_URL", "http://127.0.0.1:8080/apis/ccompat/v7")
ADMIN = os.environ.get("PG_ADMIN_DSN", "postgresql://dcg_admin:dcg_dev_admin@127.0.0.1:5432/dcg")
PRODUCED_AT_MS = 1_797_211_960_000
CASES = ROOT / "tests/catalog/cases"
GIT_ID = ("-c", "user.name=drill", "-c", "user.email=drill@localhost")


class DrillFailed(AssertionError): ...


def show(label: str, value: object) -> None:
    print(f"  {label}: {value}")


def expect(label: str, ok: bool, value: object) -> None:
    show(label, f"{value} [{'ok' if ok else 'WRONG'}]")
    if not ok:
        raise DrillFailed(label)


def with_registry_down(stop: Callable[[], None], start: Callable[[], None], body: Callable):
    try:
        stop()
        return body()
    finally:
        start()


def registry_reachable(url: str = REGISTRY) -> bool:
    try:
        return httpx.get(f"{url}/subjects", timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


def new_registration_fails_closed(url: str, sb) -> tuple[bool, int]:
    other = {**sb.schema, "name": "OutageProbe"}
    try:
        SchemaCache(url, sb.work / "cold", sb.subject).id_for(other)
        lookup_closed = False
    except RegistryUnavailable:
        lookup_closed = True
    with (
        tempfile.TemporaryDirectory(prefix="drill-") as tmp,
        mock.patch.dict(os.environ, {"REGISTRY_URL": url}),
    ):
        files = {p.name: p.read_text() for p in sb.dir.iterdir()}
        repo, _ = gate_repo(Path(tmp), [files], "contracts/wiki.recentchange/v1")
        code = register_main(
            ["--repo", str(repo), "--contract", str(repo / "contracts/wiki.recentchange/v1")]
        )
    return lookup_closed, code


def docker_stop_registry() -> None:
    subprocess.run(["docker", "stop", "dcg-registry"], check=True, capture_output=True)


def docker_start_registry() -> None:
    subprocess.run(["docker", "start", "dcg-registry"], check=True, capture_output=True)
    for _ in range(60):
        try:
            if httpx.get(f"{REGISTRY}/subjects", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    raise DrillFailed("registry did not come back within 60 s")


@contextlib.contextmanager
def sandbox() -> Iterator[SimpleNamespace]:
    tag = uuid.uuid4().hex[:8]
    db = f"drill_{tag}"
    work = Path(tempfile.mkdtemp(prefix="drill-"))
    names = [f"drill-{tag}.raw", f"drill-{tag}.clean", f"drill-{tag}.dlq"]
    with psycopg.connect(ADMIN, autocommit=True) as c:
        c.execute(sql.SQL("create database {}").format(sql.Identifier(db)))
    stream = Stream(AMQP)
    env_patch = None
    try:
        dsn = ADMIN.rsplit("/", 1)[0] + "/" + db
        done = subprocess.run(
            ["bash", "docker/migrate.sh"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env={**os.environ, "MIGRATE_DB": db},
        )
        if done.returncode != 0:
            raise DrillFailed(f"migrate failed: {done.stderr[-300:]}")
        src = ROOT / "contracts/wiki.recentchange/v1"
        v1 = work / "contracts/wiki.recentchange/v1"
        shutil.copytree(src, v1)
        contract = yaml.safe_load((src / "contract.yaml").read_text())
        subject = f"drill-{tag}.v1"
        for prop in contract["customProperties"]:
            if prop["property"] == "registrySubject":
                prop["value"] = subject
            if prop["property"] == "streams":
                prop["value"] = names
        (v1 / "contract.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
        schema = json.loads((src / "schema.avsc").read_text())
        env_now = {
            "PG_DSN": dsn,
            "RABBITMQ_URL": AMQP,
            "REGISTRY_URL": REGISTRY,
            "SCHEMA_CACHE_DIR": str(work / "cache"),
            "CONTRACTS_DIR": str(work / "contracts"),
            "GIT_SHA": "drill",
        }
        env_patch = mock.patch.dict(os.environ, env_now)
        env_patch.start()
        for name in names:
            stream.declare(name, "1D", 100_000_000)
        reply = httpx.post(
            f"{REGISTRY}/subjects/{subject}/versions", json={"schema": json.dumps(schema)}
        )
        reply.raise_for_status()
        yield SimpleNamespace(
            tag=tag,
            dsn=dsn,
            dir=v1,
            work=work,
            raw=names[0],
            clean=names[1],
            dlq=names[2],
            schema=schema,
            subject=subject,
            schema_id=reply.json()["id"],
            stream=stream,
        )
    finally:
        if env_patch:
            env_patch.stop()
        stream.close()
        try:
            with httpx.Client(base_url=REGISTRY, timeout=30) as client:
                drop_subject(client, f"drill-{tag}.v1")
            with contextlib.closing(pika.BlockingConnection(pika.URLParameters(AMQP))) as conn:
                ch = conn.channel()
                for name in names:
                    ch.queue_delete(name)
        finally:
            with psycopg.connect(ADMIN, autocommit=True) as c:
                c.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(db)))
            shutil.rmtree(work, ignore_errors=True)


def events(sb, n: int, ms: bool = False) -> list[str]:
    text = (ROOT / "tests/fixtures/sse/recentchange.sse").read_text(encoding="utf-8")
    base = [json.loads(x[6:]) for x in text.splitlines() if x.startswith("data: ")]
    out = []
    for i in range(n):
        event = json.loads(json.dumps(base[i % len(base)]))
        event["meta"]["id"] = f"{sb.tag}-{i}"
        if ms:
            event["timestamp"] *= 1000
        out.append(json.dumps(event))
    return out


def publish(sb, lines: Sequence[str]) -> None:
    for start in range(0, len(lines), 1000):
        raw, dead = producer.encode_events(
            lines[start : start + 1000], sb.schema_id, wire.parse(sb.schema), PRODUCED_AT_MS
        )
        if dead:
            raise DrillFailed(f"producer dead-lettered {len(dead)}")
        sb.stream.publish_batch(sb.raw, raw)


def validate(sb, stop_after: int) -> int:
    with psycopg.connect(sb.dsn, autocommit=True) as conn:
        return validator.run(validator.context(sb.dir), sb.stream, conn, stop_after)


def count(sb, stream: str) -> int:
    return sum(1 for _ in sb.stream.read_range(stream, 0, sb.stream.tail_offset(stream)))


def scalar(sb, query: str):
    with psycopg.connect(sb.dsn) as c:
        return c.execute(query).fetchone()[0]


def gate_repo(tmp: Path, commits: Sequence[dict[str, str]], rel: str) -> tuple[Path, list[str]]:
    repo = tmp / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    shas = []
    for files in commits:
        target = repo / rel
        shutil.rmtree(target, ignore_errors=True)
        target.mkdir(parents=True)
        for name, text in files.items():
            (target / name).write_text(text)
        git(repo, "add", "-A")
        git(repo, *GIT_ID, "commit", "-qm", "step")
        shas.append(git(repo, "rev-parse", "HEAD").strip())
    return repo, shas


def gate(repo: Path, base: str, head: str, out: Path, prefix: str) -> tuple[int, dict]:
    argv = ["--repo", str(repo), "--base", base, "--head", head, "--out", str(out)]
    code = check_main([*argv, "--subject-prefix", prefix])
    return code, json.loads((out / "gate-report.json").read_text())


def field_removed() -> None:
    src = ROOT / "contracts/wiki.recentchange/v1"
    base = {p.name: p.read_text() for p in src.iterdir()}
    schema = json.loads(base["schema.avsc"])
    schema["fields"] = [f for f in schema["fields"] if f["name"] != "bot"]
    contract = yaml.safe_load(base["contract.yaml"])
    major, minor, _ = str(contract["version"]).split(".")
    contract["version"] = f"{major}.{int(minor) + 1}.0"
    for table in contract["schema"]:
        table["properties"] = [p for p in table["properties"] if p["name"] != "bot"]
    readers = yaml.safe_load(base["consumers.yaml"])
    for consumer in readers["consumers"]:
        consumer["fields"] = [f for f in consumer["fields"] if f != "bot"]
    head = {
        **base,
        "consumers.yaml": yaml.safe_dump(readers, sort_keys=False),
        "schema.avsc": json.dumps(schema, indent=2),
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
    }
    with tempfile.TemporaryDirectory(prefix="drill-") as tmp:
        repo, (b, h) = gate_repo(Path(tmp), [base, head], "contracts/wiki.recentchange/v1")
        code, report = gate(repo, b, h, Path(tmp) / "out", f"drill-{uuid.uuid4().hex[:6]}-")
    consumers = sorted({a["id"] for a in report["affected"]})
    checks = sorted({f["check"] for f in report["findings"]})
    show("change", "head drops field bot (no default) from contract and Avro schema")
    show("findings", ",".join(checks))
    expect("check exit", code == 1, code)
    expect("compatibility check fired", "REG" in checks, "REG")
    expect("consumers named", {"lander", "spark-daily"} <= set(consumers), ",".join(consumers))


def case_commits(case: Path, head_proto: str | None = None) -> list[dict[str, str]]:
    shared = case / "consumers.yaml"
    versions = sorted((case / "versions").iterdir(), key=lambda p: (len(p.name), p.name))
    commits = []
    for folder in [*versions, case / "head"]:
        files = {p.name: p.read_text() for p in folder.iterdir()}
        if shared.exists():
            files.setdefault("consumers.yaml", shared.read_text())
        commits.append(files)
    if head_proto:
        commits[-1]["schema.proto"] = head_proto
    return commits


def proto_number_reuse() -> None:
    case = CASES / "proto-buf-number-reused-different-type"
    commits = case_commits(case)
    fixed_proto = commits[-1]["schema.proto"].replace(
        "  int32 edit_count = 12;",
        '  reserved 12;\n  reserved "edit_note";\n  int32 edit_count = 13;',
    )
    runs = {}
    for name, steps in (("reused", commits), ("reserved", case_commits(case, fixed_proto))):
        with tempfile.TemporaryDirectory(prefix="drill-") as tmp:
            repo, (*_, b, h) = gate_repo(Path(tmp), steps, "contracts/case/v1")
            prefix = f"drill-{name}-{uuid.uuid4().hex[:6]}-"
            runs[name] = gate(repo, b, h, Path(tmp) / "out", prefix)
    code_bad, report_bad = runs["reused"]
    code_ok, report_ok = runs["reserved"]
    fired = sorted({f["check"] for f in report_bad["findings"]})
    show("change", "field number 12 (string edit_note) reused as int32 edit_count")
    show("findings", ",".join(fired))
    expect("number reused: exit 1 via buf", code_bad == 1 and "BUF" in fired, code_bad)
    left = [f["message"] for f in report_ok["findings"]]
    expect("with reserved and a new number: exit 0", code_ok == 0, f"{code_ok} {left}")


def registry_outage(n: int = 500) -> None:
    with sandbox() as sb:
        publish(sb, events(sb, 10))
        expect("warm-up: validator reads the schema from the registry", validate(sb, 9) == 0, 10)

        def during_outage() -> None:
            expect("registry down", not registry_reachable(), "unreachable")
            publish(sb, events(sb, n))
            expect("validator on disk cache after outage", validate(sb, 10 + n - 1) == 0, n)
            expect("clean records", count(sb, sb.clean) == 10 + n, count(sb, sb.clean))
            closed, code = new_registration_fails_closed(REGISTRY, sb)
            expect("lookup of a new schema fails closed", closed, "RegistryUnavailable")
            expect("register exits non-zero", code != 0, code)

        with_registry_down(docker_stop_registry, docker_start_registry, during_outage)
        expect(
            "registry back", httpx.get(f"{REGISTRY}/subjects", timeout=5).status_code == 200, 200
        )


def rows(sb, query: str) -> list[tuple]:
    with psycopg.connect(sb.dsn) as c:
        return c.execute(query).fetchall()


def break_the_stream(sb, n: int) -> int:
    publish(sb, events(sb, n, ms=True))
    code = validate(sb, n - 1)
    expect("validator returns HALTED", code == validator.HALTED, code)
    opened = scalar(sb, "select count(*) from ops.halt where closed_at is null")
    expect("open halt rows", opened == 1, opened)
    committed = scalar(
        sb,
        "select coalesce(max(last_offset), -1) + 1 from ops.stream_commit"
        " where consumer_id = 'validator'",
    )
    expect("offsets committed before the halt", committed >= 500, committed)
    other = scalar(sb, "select count(*) from ops.dlq_index where rule_id <> 'R006'")
    expect("dlq rows with a rule other than R006", other == 0, other)
    indexed = scalar(sb, "select count(*) from ops.dlq_index")
    expect(
        "dlq index rows >= ms records processed", indexed >= committed, f"{indexed} >= {committed}"
    )
    in_dlq = {d.headers["src_offset"] for d in sb.stream.read_range(sb.dlq, 0, 10**9)}
    missing = set(range(committed)) - in_dlq
    expect("committed offsets missing from rc.dlq", not missing, len(missing))
    expect("ms records in rc.clean", count(sb, sb.clean) == 0, 0)
    code = reconcile.main(["--from", "0", "--to", str(committed)])
    expect("reconcile over committed offsets", code == 0, f"exit {code}")
    return committed


def semantic_break(n: int = 2000) -> None:
    with sandbox() as sb:
        show("injected", f"{n} records, timestamp in ms on subject {sb.subject}")
        break_the_stream(sb, n)
        alerts = rows(sb, "select owner from ops.alert where severity = 'page'")
        expect("page alert to the contract owner", alerts == [("wiki-ingest-oncall",)], alerts)


def replay_10k(n: int = 10_000) -> None:
    with sandbox() as sb:
        break_the_stream(sb, n)
        closed = halt.resume_main(
            ["--contract", "wiki-recentchange", "--suppress-until", "tail", "--note", "drill fix"]
        )
        expect("resume closes the halt", closed == 0, closed)
        expect("backlog drains", validate(sb, n - 1) == 0, 0)
        in_dlq = scalar(sb, "select count(*) from ops.dlq_index where rule_id = 'R006'")
        expect("dead letters held", in_dlq == n, in_dlq)
        args = ["--contract", str(sb.dir), "--rule", "R006", "--fix", "ts_ms_to_s"]
        expect("replay", replay.main([*args, "--limit", "10000"]) == 0, "exit 0")
        expect("landed once", count(sb, sb.clean) == n, count(sb, sb.clean))
        expect("replay again", replay.main([*args, "--limit", "10000"]) == 0, "exit 0")
        expect("second run lands 0", count(sb, sb.clean) == n, count(sb, sb.clean))
        triaged = scalar(sb, "select count(*) from ops.dlq_index where triage = 'replayed'")
        expect("triaged replayed", triaged == n, triaged)
        code = reconcile.main(["--from", "0", "--to", str(n)])
        expect("reconcile", code == 0, f"exit {code}")


DRILLS = {
    "field-removed": field_removed,
    "proto-number-reuse": proto_number_reuse,
    "registry-outage": registry_outage,
    "semantic-break": semantic_break,
    "replay-10k": replay_10k,
}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drill")
    parser.add_argument("name", choices=sorted(DRILLS))
    parser.add_argument("--n", type=int)
    args = parser.parse_args(argv)
    if args.n and "n" not in inspect.signature(DRILLS[args.name]).parameters:
        parser.error(f"{args.name} takes no --n")
    kwargs = {"n": args.n} if args.n else {}
    print(f"drill {args.name}")
    try:
        DRILLS[args.name](**kwargs)
    except DrillFailed as e:
        print(f"RESULT FAIL: {e}")
        return 1
    print("RESULT PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())

import json
import os
import shutil
import subprocess
import uuid
from pathlib import Path

import httpx
import pytest
import yaml

from contractgate.registry import DEFAULT_REGISTRY

ROOT = Path(__file__).resolve().parents[3]
V1_DIR = ROOT / "contracts/wiki.recentchange/v1"
REGISTRY_URL = os.environ.get("REGISTRY_URL", DEFAULT_REGISTRY)
LOGICAL = {"string": "string", "int": "integer", "long": "integer", "boolean": "boolean"}


def git(repo: Path, *args: str) -> str:
    cmd = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@localhost", *args]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


def commit_dir(repo: Path, rel: str, files: dict[str, str], msg: str = "change") -> str:
    target = repo / rel
    shutil.rmtree(target, ignore_errors=True)
    target.mkdir(parents=True)
    for name, text in files.items():
        (target / name).write_text(text)
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", msg)
    return git(repo, "rev-parse", "HEAD")


def v1_files() -> dict[str, str]:
    return {p.name: p.read_text() for p in V1_DIR.iterdir()}


def subject(tag: str) -> str:
    return f"t-{tag}-{uuid.uuid4().hex[:8]}"


def record(*fields: dict) -> dict:
    return {"type": "record", "name": "R", "namespace": "t", "fields": list(fields)}


def mini_files(
    registry_subject: str,
    fields: list[dict],
    compatibility: str = "FULL_TRANSITIVE",
    readers: list[str] | None = None,
) -> dict[str, str]:
    props = []
    for f in fields:
        t = f["type"]
        nullable = isinstance(t, list) and "null" in t
        base = next(b for b in t if b != "null") if isinstance(t, list) else t
        props.append(
            {
                "name": f["name"],
                "logicalType": LOGICAL[base],
                "physicalType": json.dumps(t) if isinstance(t, list) else t,
                "required": not nullable,
            }
        )
    contract = {
        "apiVersion": "v3.2.0",
        "kind": "DataContract",
        "id": "t-mini",
        "version": "1.0.0",
        "status": "active",
        "schema": [{"name": "r", "logicalType": "object", "properties": props}],
        "customProperties": [
            {"property": "registrySubject", "value": registry_subject},
            {"property": "compatibility", "value": compatibility},
            {"property": "schemaFile", "value": "schema.avsc"},
        ],
    }
    consumers = {
        "contract": "t-mini",
        "major": 1,
        "consumers": [
            {
                "id": "reader",
                "owner": "team-a",
                "contact": "team-a-oncall",
                "fields": [fields[0]["name"]] if readers is None else readers,
            }
        ],
    }
    return {
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "schema.avsc": json.dumps(record(*fields)),
        "consumers.yaml": yaml.safe_dump(consumers, sort_keys=False),
    }


def proto_files(body: str, props: list[tuple[str, str]], readers: list[str]) -> dict[str, str]:
    files = mini_files("t-proto", [{"name": "a", "type": "string"}], readers=readers)
    contract = yaml.safe_load(files["contract.yaml"])
    contract["schema"][0]["properties"] = [
        {"name": n, "logicalType": "string" if t == "string" else "integer", "physicalType": t}
        for n, t in props
    ]
    contract["customProperties"][2]["value"] = "schema.proto"
    return {
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "schema.proto": f'syntax = "proto3";\npackage t;\nmessage M {{\n{body}}}\n',
        "consumers.yaml": files["consumers.yaml"],
    }


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    path = tmp_path / "repo"
    path.mkdir()
    git(path, "init", "-q", "-b", "main")
    return path


@pytest.fixture
def cleanup_subjects():
    made: list[str] = []
    yield made
    for name in made:
        httpx.delete(f"{REGISTRY_URL}/subjects/{name}")
        httpx.delete(f"{REGISTRY_URL}/subjects/{name}", params={"permanent": "true"})

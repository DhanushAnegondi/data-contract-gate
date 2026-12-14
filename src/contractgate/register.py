import argparse
import json
import os
from collections.abc import Sequence
from pathlib import Path

import httpx
import yaml

from contractgate.git import blob, git
from contractgate.history import subject_history
from contractgate.lint import custom, schema_format
from contractgate.registry import DEFAULT_REGISTRY, request
from contractgate.report import GateInfraError, PriorVersion

SCHEMA_TYPES = {"avro": "AVRO", "protobuf": "PROTOBUF"}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="contractgate register")
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--contract", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        branch = git(args.repo, "rev-parse", "--abbrev-ref", "HEAD").strip()
        if branch != "main" or git(args.repo, "status", "--porcelain").strip():
            print(f"register: refused, needs a clean main (on {branch})")
            return 3
        text = blob(args.repo, "HEAD", args.contract / "contract.yaml")
        subject = custom(yaml.safe_load(text or "{}")).get("registrySubject")
        prior = subject_history(args.repo, "HEAD", subject).versions if subject else []
        if not prior:
            print(f"register: {args.contract} has no committed versions on main")
            return 3
        registry = os.environ.get("REGISTRY_URL", DEFAULT_REGISTRY)
        with httpx.Client(base_url=registry, timeout=30) as client:
            return _sync(client, prior)
    except GateInfraError as e:
        print(f"register: infra: {e}")
        return 3


def _canonical(text: str, fmt: str) -> str:
    return json.dumps(json.loads(text), sort_keys=True) if fmt == "avro" else " ".join(text.split())


def _sync(client: httpx.Client, prior: list[PriorVersion]) -> int:
    props = custom(prior[-1].contract)
    subject, mode, fmt = (
        props["registrySubject"],
        props["compatibility"],
        schema_format(prior[-1].contract),
    )
    listed = request(client, "GET", f"/subjects/{subject}/versions", allow=(404,))
    live = (
        []
        if listed.status_code == 404
        else [
            request(client, "GET", f"/subjects/{subject}/versions/{v}").json()["schema"]
            for v in listed.json()
        ]
    )
    config = request(client, "GET", f"/config/{subject}", allow=(404,))
    live_mode = None if config.status_code == 404 else config.json()["compatibilityLevel"]
    # the registry keeps one version per distinct schema: re-posting an earlier one returns its id
    stored: dict[str, PriorVersion] = {}
    for version in prior:
        stored.setdefault(_canonical(version.schema_text, fmt), version)
    expected = list(stored)
    if live and (live_mode != mode or [_canonical(t, fmt) for t in live] != expected[: len(live)]):
        print(
            f"register: drift on {subject}: live mode {live_mode}, {len(live)} live versions "
            f"are not a prefix of the {len(expected)} distinct on main; nothing written"
        )
        return 3
    if not live:
        request(client, "PUT", f"/config/{subject}", json={"compatibility": mode})
    for version in [stored[text] for text in expected[len(live) :]]:
        body = {"schema": version.schema_text, "schemaType": SCHEMA_TYPES[fmt]}
        if (
            request(client, "POST", f"/subjects/{subject}", json=body, allow=(404,)).status_code
            == 200
        ):
            continue
        created = request(client, "POST", f"/subjects/{subject}/versions", json=body, allow=(409,))
        if created.status_code == 409:
            print(f"register: {subject} v{version.version} rejected (409): {created.text[:300]}")
            return 1
    print(f"register: {subject} in sync, {len(expected)} versions from {len(prior)} on main")
    return 0

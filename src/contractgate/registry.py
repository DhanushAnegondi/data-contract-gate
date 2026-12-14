import json
import re

import httpx

from contractgate.report import Finding, GateInfraError, PriorVersion

DEFAULT_REGISTRY = "http://localhost:8080/apis/ccompat/v7"
FIELD_INDEX = re.compile(r"/fields/(\d+)")


def request(
    client: httpx.Client, method: str, path: str, allow: tuple[int, ...] = (), **kwargs
) -> httpx.Response:
    try:
        response = client.request(method, path, **kwargs)
    except httpx.HTTPError as e:
        raise GateInfraError(f"registry {method} {path}: {e}") from e
    if response.is_error and response.status_code not in allow:
        raise GateInfraError(
            f"registry {method} {path}: {response.status_code} {response.text[:300]}"
        )
    return response


def drop_subject(client: httpx.Client, subject: str) -> None:
    request(client, "DELETE", f"/subjects/{subject}", allow=(404,))
    request(client, "DELETE", f"/subjects/{subject}", allow=(404,), params={"permanent": "true"})


def registry_check(
    registry_url: str, subject: str, mode: str, prior: list[PriorVersion], new: str
) -> list[Finding]:
    with httpx.Client(base_url=registry_url, timeout=30) as client:
        drop_subject(client, subject)
        request(client, "PUT", f"/config/{subject}", json={"compatibility": "NONE"})
        # /versions applies a non-transitive mode to all versions; registration uses the latest
        seeded = prior if mode.endswith("_TRANSITIVE") else prior[-1:]
        for version in seeded:
            request(
                client,
                "POST",
                f"/subjects/{subject}/versions",
                json={"schema": version.schema_text},
            )
        request(client, "PUT", f"/config/{subject}", json={"compatibility": mode})
        verdict = request(
            client,
            "POST",
            f"/compatibility/subjects/{subject}/versions",
            params={"verbose": "true"},
            json={"schema": new},
        ).json()
        drop_subject(client, subject)
    if verdict["is_compatible"]:
        return []
    # the /fields/N path indexes the reader schema, which may be the old or the new one
    schemas = [json.loads(new), *(json.loads(v.schema_text) for v in seeded)]
    field_lists = [[f["name"] for f in schema["fields"]] for schema in schemas]
    return [
        Finding(
            "REG", "", _field(message, field_lists), None, None, "breaking", None, None, message
        )
        for message in verdict.get("messages") or [f"is_compatible=false under {mode}"]
    ]


def _field(message: str, field_lists: list[list[str]]) -> str | None:
    found = FIELD_INDEX.search(message)
    if not found:
        return None
    index = int(found.group(1))
    names = {names[index] for names in field_lists if index < len(names)}
    return names.pop() if len(names) == 1 else None

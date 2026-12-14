import json
import os
from pathlib import Path

import httpx
import yaml

from wikistream import wire


class RegistryUnavailable(RuntimeError): ...


class UnknownSchemaId(LookupError): ...


class SchemaCache:
    def __init__(self, registry_url: str, cache_dir: Path, subject: str) -> None:
        self._http = httpx.Client(base_url=registry_url.rstrip("/") + "/", timeout=5)
        self._dir = Path(cache_dir) / subject
        self._subject = subject
        self._memory: dict[int, wire.ParsedSchema] = {}

    def _call(self, method: str, path: str, **kwargs) -> object:
        try:
            r = self._http.request(method, path, **kwargs)
        except httpx.TransportError as e:
            raise RegistryUnavailable(f"{method} {path}: {e}") from e
        if r.status_code == 404:
            raise UnknownSchemaId(f"{method} {path}: {r.text[:200]}")
        if r.status_code >= 500:
            raise RegistryUnavailable(f"{method} {path}: HTTP {r.status_code}")
        r.raise_for_status()
        return r.json()

    def by_id(self, schema_id: int) -> wire.ParsedSchema:
        if schema_id in self._memory:
            return self._memory[schema_id]
        path = self._dir / f"{schema_id}.avsc"
        if path.exists():
            text = path.read_text()
        else:
            text = self._call("GET", f"schemas/ids/{schema_id}")["schema"]
            if self._subject not in self._call("GET", f"schemas/ids/{schema_id}/subjects"):
                raise UnknownSchemaId(f"schema {schema_id} is not under subject {self._subject}")
            self._dir.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(text)
            tmp.replace(path)
        self._memory[schema_id] = parsed = wire.parse(json.loads(text))
        return parsed

    def id_for(self, schema: dict) -> int:
        found = self._call("POST", f"subjects/{self._subject}", json={"schema": json.dumps(schema)})
        return found["id"]


def load_contract(contract_dir: Path) -> tuple[dict, dict]:
    contract = yaml.safe_load((Path(contract_dir) / "contract.yaml").read_text())
    return contract, {p["property"]: p["value"] for p in contract["customProperties"]}


def v1_dir() -> Path:
    return Path(os.environ["CONTRACTS_DIR"]) / "wiki.recentchange" / "v1"

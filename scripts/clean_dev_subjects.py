import os
import sys
from pathlib import Path

import httpx
import yaml

from contractgate.registry import DEFAULT_REGISTRY, drop_subject

ROOT = Path(__file__).resolve().parents[1]


def declared(contracts: Path) -> set[str]:
    found = set()
    for path in contracts.glob("*/v*/contract.yaml"):
        for prop in yaml.safe_load(path.read_text()).get("customProperties", []):
            if prop["property"] == "registrySubject":
                found.add(prop["value"])
    return found


def stale(live: list[str], contracts: Path) -> list[str]:
    keep = declared(contracts)
    return [s for s in live if s not in keep]


def main() -> int:
    url = os.environ.get("REGISTRY_URL", DEFAULT_REGISTRY)
    confirm = os.environ.get("CONFIRM") == "1"
    with httpx.Client(base_url=url, timeout=30) as client:
        live = client.get("/subjects").raise_for_status().json()
        doomed = stale(live, ROOT / "contracts")
        for subject in doomed:
            print(("delete " if confirm else "would delete ") + subject)
            if confirm:
                drop_subject(client, subject)
    print(f"{len(doomed)} of {len(live)} subjects {'deleted' if confirm else 'stale (dry run)'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

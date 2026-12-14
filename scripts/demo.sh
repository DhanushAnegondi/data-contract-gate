#!/usr/bin/env bash
# Demo on the running stack (`make up`, `make migrate`, `make register`, `make run` done).
# Shows the gate, live counts, a reconcile, the hourly mart, dqkit and open alerts.
# Exits non-zero if any step fails.
set -euo pipefail
cd "$(dirname "$0")/.."

PSQL=(docker exec dcg-postgres psql -U dcg_admin -d dcg)

echo "== 1. contract gate: a breaking change, then a fixed change"
uv run python - <<'PY'
import json
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import yaml

REL = "contracts/wiki.recentchange/v1"
base = {p.name: p.read_text() for p in Path(REL).iterdir()}


def variant(kind):
    schema = json.loads(base["schema.avsc"])
    contract = yaml.safe_load(base["contract.yaml"])
    readers = yaml.safe_load(base["consumers.yaml"])
    major, minor, _ = str(contract["version"]).split(".")
    contract["version"] = f"{major}.{int(minor) + 1}.0"
    if kind == "breaking":
        schema["fields"] = [f for f in schema["fields"] if f["name"] != "bot"]
        for table in contract["schema"]:
            table["properties"] = [p for p in table["properties"] if p["name"] != "bot"]
        for reader in readers["consumers"]:
            reader["fields"] = [f for f in reader["fields"] if f != "bot"]
    else:
        schema["fields"].append({"name": "edit_count", "type": ["null", "long"], "default": None})
        for table in contract["schema"]:
            table["properties"].append(
                {"name": "edit_count", "logicalType": "integer", "physicalType": '["null","long"]', "required": False}
            )
    return {
        **base,
        "schema.avsc": json.dumps(schema, indent=2),
        "contract.yaml": yaml.safe_dump(contract, sort_keys=False),
        "consumers.yaml": yaml.safe_dump(readers, sort_keys=False),
    }


def git(repo, *args):
    cmd = ["git", "-C", str(repo), "-c", "user.name=demo", "-c", "user.email=demo@localhost", *args]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


failed = False
for kind, want in (("breaking", 1), ("fixed", 0)):
    with tempfile.TemporaryDirectory(prefix="demo-") as tmp:
        repo = Path(tmp) / "repo"
        repo.mkdir()
        git(repo, "init", "-q", "-b", "main")
        shas = []
        for files in (base, variant(kind)):
            target = repo / REL
            target.mkdir(parents=True, exist_ok=True)
            for name, text in files.items():
                (target / name).write_text(text)
            git(repo, "add", "-A")
            git(repo, "commit", "-qm", "step")
            shas.append(git(repo, "rev-parse", "HEAD"))
        out = Path(tmp) / "out"
        cmd = [sys.executable, "-m", "contractgate", "check", "--repo", str(repo), "--base", shas[0],
               "--head", shas[1], "--out", str(out), "--subject-prefix", f"demo-{uuid.uuid4().hex[:6]}-"]
        run = subprocess.run(cmd, capture_output=True, text=True)
        report = json.loads((out / "gate-report.json").read_text())
        change = "drops field bot (no default)" if kind == "breaking" else "adds optional field edit_count (default null)"
        print(f"{kind} change: head {change}")
        print("  " + run.stdout.strip())
        print("  findings: " + (",".join(sorted({f["check"] for f in report["findings"]})) or "none"))
        print("  consumers named: " + ",".join(sorted({a["id"] for a in report["affected"]})))
        print(f"  gate exit={run.returncode} (expected {want})")
        failed |= run.returncode != want
sys.exit(1 if failed else 0)
PY

echo "== 2. live counts from the validator commit table (rc.raw in, rc.clean out, rc.dlq)"
"${PSQL[@]}" -c "select sum(n_in) as rc_raw_read, sum(n_out) as rc_clean, sum(n_dlq) as rc_dlq, max(last_offset) + 1 as next_raw_offset, count(*) as commits from ops.stream_commit where consumer_id = 'validator'"

echo "== 3. reconcile the newest 20,000 rc.raw offsets (inside the app image)"
B=$("${PSQL[@]}" -Atc "select max(last_offset) + 1 from ops.stream_commit where consumer_id = 'validator'")
[ -n "$B" ] || { echo "no validator commits yet: start the stack with make run and wait a minute"; exit 2; }
A=$(( B > 20000 ? B - 20000 : 0 ))
docker compose --progress quiet --profile app run --rm --no-deps -T validator python -m wikistream reconcile --from "$A" --to "$B"
echo "reconcile exit=0"

echo "== 4. newest final hour in mart.wiki_hourly: top 5 wikis"
"${PSQL[@]}" -c "select hour, wiki, events, edits, new_pages, bot_events, distinct_editors from mart.wiki_hourly where final and hour = (select max(hour) from mart.wiki_hourly where final) order by events desc limit 5"

echo "== 5. dqkit run (inside the app image)"
docker compose --progress quiet --profile app run --rm --no-deps -T -v ./dq:/app/dq:ro -e DQ_CHECKS_DIR=/app/dq/checks -e DQ_SEARCH_PATH=ops,mart validator python -m dqkit run
echo "dqkit exit=0"

echo "== 6. obskit alerts still open"
"${PSQL[@]}" -c "select at, check_id, severity, subject, owner, left(message, 70) as message from ops.alert where dedup_key not like '%#closed-%' order by at" -c "select count(*) as open_alerts, (select count(*) from ops.alert) as alerts_ever from ops.alert where dedup_key not like '%#closed-%'"

echo "DEMO OK"

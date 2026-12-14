"""Live eval for `contractgate explain`. Usage: run_eval.py --repeats 2 --out results/<name>.json

Needs ANTHROPIC_API_KEY in the environment. Every run uses an empty cache so each call is live.
"""

import argparse
import hashlib
import json
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from graders import grade

from contractgate import explain

HERE = Path(__file__).parent


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], capture_output=True, text=True, check=False
    ).stdout.strip()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be at least 1")
    paths = sorted((HERE / "reports").glob("*.json"))
    dataset_sha = hashlib.sha256(b"".join(p.read_bytes() for p in paths)).hexdigest()
    client = explain.make_client()
    runs = []
    for repeat in range(args.repeats):
        for path in paths:
            case = json.loads(path.read_text())
            with tempfile.TemporaryDirectory() as cache:
                t0 = time.monotonic()
                result = explain.explain(case["report"], client, Path(cache))
                latency = time.monotonic() - t0
            checks = grade(result, case)
            runs.append(
                {
                    "case": case["id"],
                    "slice": case["slice"],
                    "repeat": repeat,
                    "status": result["status"],
                    "reason": result.get("reason"),
                    "checks": checks,
                    "pass": all(checks.values()),
                    "note": result["note"],
                    "usage": result.get("usage"),
                    "cost_usd": result.get("cost_usd"),
                    "latency_s": round(latency, 2),
                }
            )
    names = list(runs[0]["checks"])
    per_grader = {n: {"passed": sum(r["checks"][n] for r in runs), "n": len(runs)} for n in names}
    slices = {}
    for s in sorted({r["slice"] for r in runs}):
        rows = [r for r in runs if r["slice"] == s]
        slices[s] = {"passed": sum(r["pass"] for r in rows), "n": len(rows)}
    costs = [r["cost_usd"] for r in runs if r["cost_usd"] is not None]
    lat = sorted(r["latency_s"] for r in runs)
    per_run = [
        sum(r["pass"] for r in runs if r["repeat"] == i) / len(paths) for i in range(args.repeats)
    ]
    summary = {
        "model": explain.MODEL,
        "prompt_version": explain.PROMPT_VERSION,
        "dataset_sha256": dataset_sha,
        "commit": git("rev-parse", "HEAD"),
        "dirty": bool(git("status", "--porcelain", "--", "src", "tests")),
        "command": "run_eval.py " + " ".join(sys.argv[1:]),
        "repeats": args.repeats,
        "cases": len(paths),
        "case_pass_rate_per_run": per_run,
        "per_grader": per_grader,
        "per_slice": slices,
        "mean_cost_usd": statistics.mean(costs) if costs else None,
        "latency_s": {"p50": statistics.median(lat), "max": lat[-1]},
        "runs": runs,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({k: v for k, v in summary.items() if k != "runs"}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

import argparse
import cProfile
import os
import platform
import statistics
import sys
import time
from collections.abc import Sequence
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
import drill  # noqa: E402


def machine() -> str:
    cpu = next(
        (
            x.split(":", 1)[1].strip()
            for x in Path("/proc/cpuinfo").read_text().splitlines()
            if x.startswith("model name")
        ),
        platform.processor(),
    )
    mem = next(
        x for x in Path("/proc/meminfo").read_text().splitlines() if x.startswith("MemTotal")
    )
    return f"machine: {cpu}, {os.cpu_count()} logical cores, {' '.join(mem.split())}"


def drop_subject(subject: str) -> None:
    for query in ("", "?permanent=true"):
        httpx.delete(f"{drill.REGISTRY}/subjects/{subject}{query}", timeout=10).raise_for_status()


def run_once(n: int, bad_every: int, profile_to: Path | None) -> dict:
    with drill.sandbox() as sb:
        try:
            good = drill.events(sb, n)
            bad = drill.events(sb, n, ms=True)
            lines = [bad[i] if i % bad_every == bad_every - 1 else good[i] for i in range(n)]
            t = time.perf_counter()
            drill.publish(sb, lines)
            publish_s = time.perf_counter() - t
            profiler = cProfile.Profile() if profile_to else None
            t = time.perf_counter()
            if profiler:
                profiler.enable()
            code = drill.validate(sb, n - 1)
            if profiler:
                profiler.disable()
                profiler.dump_stats(profile_to)
            validate_s = time.perf_counter() - t
            clean, dlq = drill.count(sb, sb.clean), drill.count(sb, sb.dlq)
            rules = drill.rows(
                sb, "select rule_id, count(*) from ops.dlq_index group by 1 order by 1"
            )
        finally:
            drop_subject(sb.subject)
    return {
        "n": n,
        "bad": n // bad_every,
        "validator_exit": code,
        "clean": clean,
        "dlq": dlq,
        "dlq_rules": rules,
        "publish_s": publish_s,
        "validate_s": validate_s,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="perf_validator")
    parser.add_argument("--n", type=int, default=100_000)
    parser.add_argument("--bad-every", type=int, default=100)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--profile", type=Path, help="write cProfile stats of run 1's validate")
    args = parser.parse_args(argv)
    print(machine())
    print(f"python {platform.python_version()}, n={args.n}, bad_every={args.bad_every}")
    rates, wrong = [], 0
    for run in range(1, args.runs + 1):
        r = run_once(args.n, args.bad_every, args.profile if run == 1 else None)
        rate = r["n"] / r["validate_s"]
        rates.append(rate)
        ok = (r["validator_exit"], r["clean"], r["dlq"]) == (0, r["n"] - r["bad"], r["bad"])
        wrong += not ok
        print(
            f"run={run} n={r['n']} bad={r['bad']} validator_exit={r['validator_exit']}"
            f" clean={r['clean']} dlq={r['dlq']} dlq_rules={r['dlq_rules']}"
            f" publish_s={r['publish_s']:.2f} validate_s={r['validate_s']:.2f}"
            f" ({rate:.0f} rec/s) counts={'ok' if ok else 'WRONG'}"
        )
    print(f"median validate rate: {statistics.median(rates):.0f} rec/s over {args.runs} runs")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())

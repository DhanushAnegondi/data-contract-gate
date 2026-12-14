"""Independent recompute of mart.wiki_hourly from captured rc.raw records."""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

MEASURES = ("events", "edits", "new_pages", "bot_events", "distinct_editors", "bytes_delta")


def hour_iso(ts_seconds: int) -> str:
    return datetime.fromtimestamp((ts_seconds // 3600) * 3600, tz=UTC).isoformat()


def recompute(raw_path: Path) -> tuple[dict[tuple[str, str], dict[str, int]], dict[str, int]]:
    total_raw = dlq_rows = clean_rows = 0
    best: dict[str, dict] = {}
    with raw_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            rec = json.loads(line)
            total_raw += 1
            if rec["validator_dlq_rule"] is not None:
                dlq_rows += 1
                continue
            clean_rows += 1
            prev = best.get(rec["event_id"])
            if prev is None or rec["offset"] < prev["offset"]:
                best[rec["event_id"]] = rec

    acc: dict[tuple[str, str], dict] = {}
    for rec in best.values():
        key = (rec["wiki"], hour_iso(rec["timestamp"]))
        row = acc.get(key)
        if row is None:
            row = {m: 0 for m in MEASURES} | {"_ed": set()}
            acc[key] = row
        row["events"] += 1
        row["edits"] += int(rec["type"] == "edit")
        row["new_pages"] += int(rec["type"] == "new")
        row["bot_events"] += int(rec["bot"] is True)
        if rec["editor_hash"] is not None:
            row["_ed"].add(rec["editor_hash"])
        row["bytes_delta"] += (rec["length_new"] or 0) - (rec["length_old"] or 0)

    out = {
        k: {m: (len(v["_ed"]) if m == "distinct_editors" else v[m]) for m in MEASURES}
        for k, v in acc.items()
    }
    stats = {
        "total_raw": total_raw,
        "dlq_rows": dlq_rows,
        "clean_rows": clean_rows,
        "deduped_rows": len(best),
        "duplicates_removed": clean_rows - len(best),
    }
    return out, stats


def load_mart(mart_path: Path) -> dict[tuple[str, str], dict[str, int]]:
    mart: dict[tuple[str, str], dict[str, int]] = {}
    with mart_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            rec = json.loads(line)
            key = (rec["wiki"], datetime.fromisoformat(rec["hour"]).astimezone(UTC).isoformat())
            if key in mart:
                raise ValueError(f"duplicate mart key: {key}")
            mart[key] = {m: rec[m] for m in MEASURES}
    return mart


def hour_totals(rows: dict[tuple[str, str], dict[str, int]], hr: str) -> tuple[int, dict[str, int]]:
    totals: dict[str, int] = defaultdict(int)
    vals_list = [vals for (_, h), vals in rows.items() if h == hr]
    for vals in vals_list:
        for m in MEASURES:
            totals[m] += vals[m]
    return len(vals_list), totals


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    base = Path("data/recompute")
    ap.add_argument("--raw", type=Path, default=base / "rc_raw_final_hours.jsonl")
    ap.add_argument("--mart", type=Path, default=base / "mart_wiki_hourly_final_hours.jsonl")
    args = ap.parse_args(argv)

    ours, stats = recompute(args.raw)
    mart = load_mart(args.mart)
    all_keys = sorted(set(ours) | set(mart), key=lambda k: (k[1], k[0]))
    mismatches: list[tuple[str, str, str, int, int]] = []
    matched = 0
    for wiki, hr in all_keys:
        o, m = ours.get((wiki, hr)), mart.get((wiki, hr))
        if o is None or m is None:
            mismatches.append((wiki, hr, "<row>", int(m is not None), int(o is not None)))
            continue
        diffs = [(wiki, hr, k, m[k], o[k]) for k in MEASURES if m[k] != o[k]]
        mismatches.extend(diffs)
        matched += int(not diffs)

    print(f"Input: {stats}")
    print(f"Rows: ours={len(ours)} mart={len(mart)} compared={len(all_keys)} matched={matched}")
    print(f"Mismatches: {len(mismatches)}")
    for mm in mismatches[:10]:
        print("  MISMATCH:", mm)
    print("\nPer-hour totals (mart / recomputed):")
    for hr in sorted({h for _, h in all_keys}):
        mw, mt = hour_totals(mart, hr)
        ow, ot = hour_totals(ours, hr)
        print(f"  {hr} wikis={mw}/{ow} " + " ".join(f"{k}={mt[k]}/{ot[k]}" for k in MEASURES))
    print(f"\nVERDICT: {'MATCH' if not mismatches else 'MISMATCH'}")
    return 0 if not mismatches else 1


if __name__ == "__main__":
    sys.exit(main())

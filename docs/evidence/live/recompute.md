# Independent hourly mart recompute

Live run of 2026-12-14, captured `2026-12-14T05:23Z`, covering the three final UTC hours in
`mart.wiki_hourly`: `2026-12-14T02:00:00+00:00` (partial hour from producer start at `02:59:48Z`),
`2026-12-14T03:00:00+00:00` (full hour), and `2026-12-14T04:00:00+00:00` (full hour).

## Verdict

**MATCH** — all 399 `(wiki, hour)` rows match across all 6 measures (2,394 measure comparisons, 0 mismatches).

## Method

An independent Python script (`scripts/recompute_hourly.py`, 117 lines, Python standard library only)
recomputes hourly aggregates directly from the captured `rc.raw` export (`data/recompute/rc_raw_final_hours.jsonl`)
and compares them row-by-row against the captured `mart.wiki_hourly` export
(`data/recompute/mart_wiki_hourly_final_hours.jsonl`).

Measure definitions were taken from `docs/design.md` section 5 and cross-checked against `data/recompute/README.txt`
(both agree with no differences):

1. Keep only records where `validator_dlq_rule` is `null`.
2. Deduplicate on `event_id`, keeping the record with the lowest `offset`.
3. Derive the UTC hour from event time as `floor(timestamp / 3600) * 3600`.
4. Group by `(wiki, hour)` and compute:
   - `events`: count of records
   - `edits`: count where `type == "edit"`
   - `new_pages`: count where `type == "new"`
   - `bot_events`: count where `bot is true`
   - `distinct_editors`: distinct count of non-null `editor_hash`
   - `bytes_delta`: sum of `coalesce(length_new, 0) - coalesce(length_old, 0)`
5. Compare the union of `(wiki, hour)` keys between the recomputed table and the mart export on every measure, and
   compare per-hour totals.

## Counts

| Metric | Count |
|---|---:|
| Raw `rc.raw` records read | 225,811 |
| Excluded validator dead letters (`validator_dlq_rule` non-null) | 0 |
| Clean records | 225,811 |
| Duplicate `event_id` records dropped (lowest `offset` kept) | 2 |
| Deduplicated events aggregated | 225,809 |
| Recomputed `(wiki, hour)` rows | 399 |
| `mart.wiki_hourly` rows captured (all `final = true`, `revision = 1`) | 399 |
| Rows compared (union of keys) | 399 |
| Rows matching on all 6 measures | 399 |
| Mismatches | 0 |

Both dropped duplicates were `arwiki` log events in `2026-12-14T04:00:00+00:00` (identical payloads at higher offsets).

## Comparison summary (per-hour totals)

Every value below is identical between `mart.wiki_hourly` and the independent recompute (`mart == recomputed` for every
row and every hour total). `distinct_editors` is non-additive across wikis; its column below shows the sum of per-wiki
`distinct_editors` values as an additional roll-up check alongside the exact per-row comparison.

| Hour (UTC) | Wikis | Events | Edits | New pages | Bot events | Sum of per-wiki distinct editors | Bytes delta | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 2026-12-14T02:00:00+00:00 | 24 | 291 | 158 | 20 | 172 | 86 | 561,061 | MATCH |
| 2026-12-14T03:00:00+00:00 | 196 | 113,249 | 62,602 | 5,604 | 54,631 | 3,666 | 59,995,280 | MATCH |
| 2026-12-14T04:00:00+00:00 | 179 | 112,269 | 63,728 | 5,677 | 58,205 | 3,579 | 48,161,052 | MATCH |
| **Total** | **399** | **225,809** | **126,488** | **11,301** | **113,008** | **7,331** | **108,717,393** | **MATCH** |

Mismatches: none (0).

## Rerun command

From the repository root (the repository root), with the local git-ignored captures
present under `data/recompute/`:

```bash
uv run python scripts/recompute_hourly.py
```

The script exits `0` on `MATCH` and `1` on `MISMATCH`, and accepts `--raw` and `--mart` to override the input paths.

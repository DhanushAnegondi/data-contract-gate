# ADR 0004: Parquet landing files with a Postgres manifest

Status: proposed (2026-12-14, run 2026-12-14-M0.3; amended in M0.3b after review). One-way door: the landing row shape and its 35-day retention
decide what the marts can be rebuilt from.

## Context
Postgres may hold no raw events. Marts need exact hourly and daily counts, exact distinct editors, and a rebuild path
after a bug, a late row or a DLQ replay. One writer (lander) and two readers (hourly in Python, daily in Spark).

## Decision
The lander writes one Parquet file per flush per event hour, named by the flush's stream offsets, `.tmp` then rename,
then inserts the file rows into `ops.landing_file` and one fenced `ops.stream_commit` row (the lander's offset) in
one transaction. The manifest is the only file list readers use. Aggregates are rebuilt per touched hour from the manifest files and upserted on
(wiki, hour); daily is rebuilt per day by Spark from the manifest list into `_daily/day=D/file-<max_file_id>/` and loaded in one
transaction that refuses an input older than the stored `max_file_id`.
`user` is stored only as a salted 16-byte hash (`editor_key`); exact distinct counts are kept.

## Alternatives (costed in design section 5)
- B: increment mart counters in the lander transaction. Needs a seen-event table and per-editor rows in Postgres
  (forbidden), and still needs path A for recovery. Rejected.
- Iceberg or another table format: one writer and one file layout do not need it (de-design: refuse a table format
  for one engine and one writer). Rejected by the lead too.
- Event rows in Postgres staging: forbidden by the lead.

## Consequences and reverse trigger
Readers must never list directories; they read the manifest. Retention 35 days: marts older than that cannot be
rebuilt. Spark reads Parquet natively [sp-2]; it never writes Postgres. Reverse trigger: a second engine writes the
landing, or more than 200 files in one hour directory, or p95 hourly rebuild over 30 s: then compaction or a table
format, by a new ADR.

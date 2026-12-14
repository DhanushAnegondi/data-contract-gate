# DE-08 design: data contract gate on Wikimedia recentchange

Status: proposed, amended once after review (runs 2026-12-14-M0.3, M0.3b); rulings `ledger/reviews/M0.3-*.md`, mapped in s13.
Citations: `[wm-5]`, `[A2.4]`, ... are cards in `docs/sources/*.md`; `[P1.1]` is probe P1 finding 1 in `docs/evidence/m0-probes.md`.
"unverified": a tool fact with no card or probe, proved by its owner unit's test. "est": unmeasured, M3.1 measures it.
Interfaces (CLI, env, signatures, headers, report schema): `docs/interfaces.md`. First contract: `contracts/wiki.recentchange/v1/`.

## 1. Requirements and sizing

| Dimension | Value | Evidence |
|---|---|---|
| Freshness | rc.clean newest record <= 5 min old; mart.wiki_hourly hour H final by H+75 min | contract SLA, inferred |
| Validator added latency | p99 < 20 ms (delivery received to clean confirm) | spec SLO, cited |
| Throughput | report measured max with 1% bad records; spec target 50k/s | spec, cited |
| Volume | 50 events/s average, 500/s peak | est; no published rate [wm-6]; M3.1 measures |
| Consistency | effectively-once at every sink: at-least-once streams + dedup on event_id / src_offset | design |
| Recovery | RPO 0 inside stream retention (7 d); marts rebuild from landing (35 d) | design |
| PII | `user` is personal (IP for logged-out editors); hashed to editor_key at landing; marts hold counts only | data-governance |
| Gate | PR gate < 90 s; 0 breaking changes reach a registered subject | spec SLO |

Sizing (est): Avro body 30 B measured for a short fixture (scratch); real records about 120 B plus 100 B of headers.
50/s x 220 B x 86,400 = 0.95 GB/day per stream, 6.7 GB per 7 d. Landing Parquet about 40 B/row, 4.3 M rows/day =
0.17 GB/day, 6 GB per 35 d. At 10x the 10 GB cap per stream holds about 1 day: a disk or retention decision (ADR 0002).
Marts: about 900 wikis x 24 h = 22k hourly rows/day (est); daily 330k rows/year.

## 2. Contract v1 (`contracts/wiki.recentchange/v1/`)

ODCS v3.2.0 [A8.1], id `wiki-recentchange` (no `.`: the schema types top-level `id` as a plain string, but nested
StableIds reject `.`, so the id follows the same rule); 0 errors against the pinned JSON Schema (scratch, rerun M0.3b). Owner: team `wiki-ingest`, on-call `wiki-ingest-oncall` [A8.7].
Subject `wiki.recentchange.v1`, FULL_TRANSITIVE (ADR 0001). Grain: one row per recentchange event; key `event_id`
(`meta.id`, "Unique ID of this event" [wm-5]). Event time: `timestamp`, Unix seconds [wm-5]. Delete model: none
(append-only source). Producer never registers (`auto.register=false` semantics [A4.3]).

| Field | Avro | Source [wm-5] | Rules |
|---|---|---|---|
| event_id | string | meta.id | R001 length >= 1 (not-null and not-empty) |
| wiki | string | wiki | R002 regex `^[a-z0-9_]{2,64}$` |
| type | string | type (no enum in source) | R003 in {edit, new, log, categorize, external} |
| namespace | int | namespace | R004 between -2 and 32767 (bound inferred) |
| title | string | title | R005 length 1..255 (bound inferred) |
| user | ["null","string"] = null | user | Q01 null rate <= 1% per 5 min (obskit, not per record) |
| bot | boolean | bot | Avro non-null |
| minor | ["null","boolean"] = null | minor | none |
| timestamp | long, unit s | timestamp | R006 between 1e9 and 9,999,999,999; R007 <= produced_at + 300 s; R008 >= produced_at - 86,400 s |
| length_old, length_new | ["null","long"] = null | length.old/new | R009, R010 between 0 and 2^31-1 when present |

R006 is the seconds-to-milliseconds catch: a ms value (1.7e12) fails, a seconds value passes (scratch check).
R007 and R008 compare with the producer header `produced_at_ms`, never the validator clock, so a replay re-evaluates
the same way. R008 reads SLA `maxLateness` (24 h), which makes hourly and daily totals converge (section 5).
System rule ids (not in the contract), by DLQ stage: producer P01 (SSE JSON does not map); validator D01 (bad magic
byte or short payload), D02 (schema id unknown or not under the contract subject), D03 (Avro decode error);
translator T01 (output fails the v2 contract).
SLAs (`slaProperties` [A8.6]): latency 5 m, allowedLateness 10 m, maxLateness 24 h, timeOfAvailability H+75m,
maxViolationRate 5% (halt), warnViolationRate 0.1%, retention 7 d, dlqTriage 1 d.
Consumers (`consumers.yaml`): lander, hourly-aggregate, spark-daily, freshness-monitor, wiki-trends-dashboard, internal
translator-v2; `fields` = source fields a consumer depends on, directly or through a derived column (`user` via
`editor_key`, `timestamp` via the hour). `internal: true`: a reader that stays on v1 after retirement (section 7).

## 3. Streams

All are RabbitMQ streams (`x-queue-type=stream` [rmq-1]), single node, one ordering domain each.

| Stream | Retention [rmq-2] | Writer | Readers | Body |
|---|---|---|---|---|
| rc.raw | x-max-age 7D, x-max-length-bytes 10 GB | producer, replay (P01) | validator | Confluent wire: byte 0, 4-byte big-endian id, Avro binary [A4.1, A4.2] |
| rc.clean | 7D, 10 GB | validator, replay | lander, translator, reconcile | original rc.raw bytes, unchanged |
| rc.dlq | 14D, 2 GB | producer, validator, translator | replay | the failing stage's input bytes (raw JSON for P01) |
| rc.v2.clean | 7D, 10 GB | translator, replay (T01) | lander after migration | v2 wire bytes |

Retention (streaming rule 12): detection 24 h + fix 3 d + catch-up (10k at >= 1k/s est = 10 s) = about 4 d < 7 d.
Headers: interfaces section 4. Each delivery carries `x-stream-offset` [P2.1]; the validator copies it to `src_offset`.
Ordering promise: rc.clean holds non-replayed records in rc.raw offset order (one validator, one publishing channel,
batches published in order). Replayed records carry `replay=1` and an older `src_offset`. A crash can repeat up to one
commit window (1 s) of records; readers dedup on `event_id`. No reader keeps per-key state, so key order is not promised.
All broker calls go through `wikistream.rmq.Stream` (interfaces section 5). Acks are credit only; stored offsets live
in Postgres. Every stream consumer takes a session `pg_try_advisory_lock` on (consumer_id, stream) before its first
read (not granted: exit 4); the fenced `ops.stream_commit` insert stays as the second guard.

## 4. Producer and validator

Producer: SSE from `https://stream.wikimedia.org/v2/stream/recentchange` [wm-1], User-Agent `WIKI_UA` [wm-4]; reconnect
on the 15-minute cut [wm-3] with `Last-Event-ID` [wm-2] kept in `ops.producer_state` each second (ids are timestamps,
so a resume can resend; dedup on `event_id`). Schema id by lookup `POST /subjects/{subject}` [A2.2], cached on disk,
never registered. `publish_batch` to rc.raw per 100 messages or 100 ms, one confirm wait per batch [rmq-6, pika-2].

Validator loop (one process, one consumer, pika 1.5.1 behind `wikistream.rmq` [pika-4], deprecated [P2.4]):
1. Start: take the advisory lock; refuse to consume while `ops.halt` has an open row for the contract. Next offset =
   `max(last_offset) + 1` in `ops.stream_commit` for (validator, rc.raw), 0 on first start; prefetch 2,000 [P2.3].
2. Batch: up to 1,000 deliveries or 10 ms after the first one; `consume` yields an idle tick after 10 ms without a
   delivery, so a lone record is processed on time.
3. Decode with `wire.decode`: D01 split error; schema by id from memory, then `SCHEMA_CACHE_DIR/{id}.avsc`, then
   `GET /schemas/ids/{id}` and `GET /schemas/ids/{id}/subjects` [A2.2], which must list the contract subject. Not
   found (40403 family, exact status unverified [A2.6]) or another subject's id: D02. Registry unreachable: transient,
   stop and retry with backoff 1..60 s, no ack, no DLQ (streaming rule 5). Writer = cached schema, reader = contract
   `schema.avsc` [A5.2, A6.3]; any decode exception: D03 (exception type unverified [A6.4]).
4. Rules: decoded rows into one `pyarrow` table; each contract rule is one compute expression giving a boolean column;
   a row's verdict is its first failing rule in id order (pyarrow compute API unverified, proved by M1.3 tests).
5. Publish: `publish_batch` the DLQ records, then the clean records. Then `ack` the batch's last tag.
6. Commit every 1 s or 10,000 records, one Postgres transaction: `ops.stream_commit` fenced on `first_offset =
   previous last_offset + 1` (`on conflict do nothing`; 0 rows: exit 4); the `ops.dlq_index` rows; `ops.metric` rows
   `clean_rows`, `null_user_rows`, `max_produced_at_ms`; the `ops.halt` row if the breaker tripped; the
   `ops.consumer_version` heartbeat.
7. Breaker (a class inside `validator.py`): per batch add (now, n_in, n_dlq) to a 300 s window, counting only offsets
   above `suppress_until_offset` of the last closed halt (a batch straddling it is split). Trip when window n_in >=
   500 and n_dlq / n_in > maxViolationRate (5%).

Halt: finish the batch, commit at once with the `ops.halt` row in that transaction, page the owner through obskit
(dedup key per halt, re-sent on restart), cancel the consumer, check `ops.halt` every 30 s; rc.raw keeps filling.
`wikistream resume --suppress-until <offset|tail>` (`tail` = `tail_offset('rc.raw') - 1`) closes the halt; records up
to that offset still dead-letter one by one outside the breaker window, so the broken backlog drains to rc.dlq.

DLQ writers: producer (P01), validator, translator (T01). Each publishes with confirm, then inserts its
`ops.dlq_index` rows, then commits its progress; index and commit share one transaction (`ops.stream_commit`, or
`ops.producer_state` for the producer). `dlq_key` = `<stage>:<input_stream>:<input_offset>`: `validator:rc.raw:<n>`,
`translator:rc.clean:<n>`, `producer:sse:<meta.id>` (sha256 of the raw line when meta.id is missing). The root rc.raw
offset is the separate header and column `src_offset` (none for P01). Other headers: interfaces section 4.

Replay: `wikistream replay --rule R006 --fix ts_ms_to_s --limit 10000` reads rc.dlq `read_range(0, tail)`, keeps
untriaged `dlq_key`s, dedups them in memory (a crash repeats DLQ records), applies the named fix (one today: timestamp
// 1000 when >= 1e11) and routes by stage: validator -> re-validate -> rc.clean; translator -> re-translate ->
rc.v2.clean; producer -> re-map -> rc.raw. Output has `replay=1` and the root `src_offset`; one transaction then marks
the batch `replayed`. A crash between publish and mark repeats the publish (dedup on `event_id`); a second run
publishes 0; still-failing records stay untriaged and are listed. `--discard --note` marks without publishing.

`wikistream reconcile --from A --to B` (exit 0 or 1) proves every input delivered or dead-lettered: C = `src_offset` in
[A, B) of rc.clean `replay=0` records (`read_range` to `tail_offset`), D = same of validator-stage `ops.dlq_index` rows.
Pass iff C union D = [A, B), C and D disjoint, validator `ops.stream_commit` rows clamped to [A, B) contiguous and
summing to B - A, n_in = n_out + n_dlq per row (CHECK; per-message offsets measured for 5 messages [P2]).

## 5. Landing and aggregation write path

Lander: consumes rc.clean (later rc.v2.clean, env `LANDER_STREAM`); flush every 60 s (idle ticks included) or 50,000
records. Each record maps to one landing row: `src_offset, event_id, wiki, type, namespace, editor_key, bot, minor,
event_ts_ms, length_old, length_new, produced_at_ms`; `editor_key` = first 16 bytes of sha256(`DCG_EDITOR_SALT` +
user), null when user is null. A flush writes one file per event hour:
`$LANDING_DIR/wiki-recentchange/event_date=YYYY-MM-DD/hour=HH/{stream}-{first:015d}-{last:015d}.parquet`
(first, last = the flush's offsets), `.tmp` then rename. One transaction then inserts the `ops.landing_file` rows, one
fenced `ops.stream_commit` row (n_out = rows landed; 0 rows: exit 4) and `ops.metric` `max_produced_at_ms` (replay=0
records); then the batch is acked. Lander offset = `max(last_offset) + 1` in `ops.stream_commit`. Readers use the
manifest only: a file renamed before a crash is ignored and the next flush covers its offsets again.

Hourly aggregate (`wikistream hourly`, all in `hourly.py`, loop every 60 s, last-done watermark
`ops.job_watermark['hourly']` = max file_id done): touched hours = event hours of new files, plus hours whose final
flag flips. Event watermark = max over manifest files of least(max_event_ms, max_produced_at_ms), so one skewed event
(R007 allows +300 s) cannot close an hour early; hour H is final when watermark - 10 min >= H + 1 h. Each touched hour
is rebuilt in full from its manifest files: dedup on `event_id` keeping the lowest `src_offset`, group by wiki: events,
edits (type=edit), new_pages (type=new), bot_events, distinct_editors (count distinct editor_key), bytes_delta (sum
coalesce(length_new,0) - coalesce(length_old,0)). One transaction upserts the rows on (wiki, hour), deletes that
hour's rows whose wiki vanished, and moves the watermark. An update runs only when values differ; `revision` rises
only when the stored row was already final. No `now()`; event time decides the hour. Final-hour rebuild cadence: M3.1.

Daily (`make daily DAY=D`, Spark on demand, allowed once the event watermark passes D + 2 days 01:00):
`wikistream daily-inputs --day D` writes the manifest file list and max file_id; `spark/daily.py` reads exactly those
files [sp-2], session time zone UTC [sp-6], dedups `event_id` keeping the lowest `src_offset`, groups by wiki with
`count_distinct(editor_key)` (exactness not stated [sp-7]: a test compares it with a Python set on a fixture), and
writes Parquet to `$LANDING_DIR/_daily/day=D/file-<max_file_id>/` (overwrite is not atomic [sp-5], so each input set
gets its own directory; the loader runs only after spark-submit exits 0). `wikistream load-daily --day D
--max-file-id N` refuses (exit 2) when N is below day D's stored `max_file_id`; otherwise one transaction upserts day
D (`revision` + 1 when values change), deletes wikis absent from the input and stores N. Spark never writes Postgres.

Reconciliation (dqkit `dq/checks/hourly_vs_daily.error.sql`): only days whose daily `max_file_id` covers every
manifest file of the day and is <= `ops.job_watermark['hourly']`. Full outer join of mart.wiki_daily with the 24
hourly rows summed per wiki: events, edits, new_pages, bot_events and bytes_delta equal exactly; distinct_editors lies
in [max hourly, sum hourly]; a wiki on one side only is a violation. Days with a newer manifest file are reported by
`daily_stale.warn.sql` and rerun.

Mart promise: grain (wiki, hour UTC) and (wiki, day UTC) by primary keys. Additive: events, edits, new_pages,
bot_events, bytes_delta; non-additive: distinct_editors. Restated in place by a late row (<= 24 h, R008) or a replay
(<= 14 d); `revision` on both marts counts changes to final rows. As-reported at close: not kept (R1).

Two write paths, costed (est, no data sample yet; 1x = 50 events/s):

| Cost | A: per-flush Parquet per event hour + manifest, rebuild touched hours (pick) | B: arrival Parquet + increment mart counters in the lander transaction |
|---|---|---|
| Code size | lander 150 + hourly 120 + manifest SQL 40 = about 310 lines | lander+increment 220 + seen-event dedup 60 + rebuild path for recovery 120 = about 400 |
| Postgres writes/day 1x | 1,900 manifest rows + about 430k upsert attempts (300 active wikis x 60 rebuilds x 24 h, est), most skipped by the distinct-from guard | 1,440 increment tx x about 300 rows = 430k upserts + 4.3 M seen-event rows for dedup |
| Bytes read/day 1x / 10x | about 8 GB / 80 GB local Parquet (current hour re-read each minute) | about 0 / 0 |
| Distinct editors | exact per hour from the files | needs per-(hour, editor) rows in Postgres: raw-like data, forbidden |
| Failure modes | orphan file (ignored, manifest-only reads); duplicate flush (dedup event_id) | double increment unless fenced; seen-set growth; replay dedup state; counters drift with no self-heal |
| Recovery time | delete mart rows, rerun hourly over the manifest: 1 day = 0.17 GB read, under 1 min est | truncate counters and seen-set, then run path A anyway |

Pick A: the full rebuild per hour is the default (de-design rule 4), it keeps exact distinct editors, and B needs A
for recovery. Reverse trigger: p95 hourly run > 30 s, or > 200 files in one hour directory (then add compaction), or a
second engine writes the landing (then a table format, ADR 0004).

## 6. CI gate (`python -m contractgate check`)

CI checks out with fetch-depth 0; a shallow repository exits 3 (fail closed). Steps in order; findings feed the
report; an infrastructure error stops with exit 3:
1. Format from the `customProperties.schemaFile` extension (`.avsc` Avro, `.proto` Protobuf); it picks lint and history.
2. Lint every `contracts/*/v*/contract.yaml`: pinned ODCS JSON Schema dated snapshot [A8.2]; unique rule ids; the
   schema file parses; field list, `required` and type agree with it; every consumer field exists; `customProperties`
   has registrySubject and compatibility. Against base, for an existing dir: contract id, major, registrySubject and
   format unchanged; a PR that drops a consumer changes nothing else. 20 malformed fixtures must all fail (result 3).
3. Changed contracts: `git diff --name-only base...head -- contracts/`.
4. Prior versions, one resolver `prior_versions` for check, catalog and register: `git log --first-parent --reverse
   --format=%H <base> -- <dir>/<schemaFile>`, `git show <sha>:<path>`, consecutive equal snapshots collapsed. Git main
   is the record of registered versions (R1). A dir present at base with empty history exits 3; an empty baseline is a
   bootstrap only for a dir absent at base. In CI the registry is an empty service container: the gate sets
   `PUT /config/{subject}` [A2.5] to the base contract's compatibility (global default NONE [P1.3]) and registers the
   prior versions in order into that throwaway registry.
5. REG, authoritative for schema compatibility: `POST /compatibility/subjects/{subject}/versions?verbose=true` (all
   versions, never `/latest` [P1.1]); `is_compatible=false` is breaking; messages name the field (`b at /fields/1` [P1]).
6. RES: fastavro witnesses in both directions against every prior version, one record per union branch and per enum
   symbol of each changed field, written with one schema, read with the other [A5, A6.2, A6.3]; a decode error or a
   resolved value other than the expected one is breaking.
7. BUF (Protobuf): `buf breaking <dir> --against '.git#ref=<sha>,subdir=<dir>'` [A7.1] for every prior sha (`subdir`
   key unverified), `breaking.use: [FILE]` (strictest: wire, same type, number and name reservation) [A7.2, A7.3];
   number reuse fails, `reserved 7;` fixes it [A7.4].
8. Semantic diff of each prior `contract.yaml` against head; all of these are breaking in place under FULL_TRANSITIVE:
   S01 a field's accepted domain changed in either direction: in_set, nullability, range, length, regex, a rule added
   or removed, or an SLA a rule reads (maxLateness for R008). S02 key fields changed (set or position order).
   S03 unit or logicalType changed (ODCS or Avro). S04 Avro default of an existing field added, changed or removed.
   S05 promise SLA loosened (latency, allowedLateness, timeOfAvailability, retention, dlqTriage, violation rates).
   S06 field removed or renamed that a consumer reads, even when a default keeps the schema compatible.
   S07 compatibility mode downgraded (ADR 0001). Safe, no finding: description, tags, owner members, a new optional
   field with a default and no rule.
9. Affected consumers: base `consumers.yaml` union head additions, same major. A finding that rejects whole records
   (S01 tightening or a new rule) or has no field (S02, S07, an unparsed registry message) affects every consumer;
   any other affects consumers whose `fields` hold the field.
10. Report: `gate-report.json` (schema: interfaces section 6) and `gate-comment.md` (outcome, findings, affected
   consumers with owner and contact, the required path: v2 by expand and contract). `contractgate explain` (M1.7) writes
   a sidecar `explain.md` and never changes the exit code. The workflow (M2.2) posts both in the PR comment found by
   the marker `<!-- contract-gate -->`.
11. Exit: 0 pass, 1 breaking, 2 lint or invalid contract, 3 infrastructure.

Registration (`contractgate register`, `make register` on a clean main after the gate passed, R1) is a sync: the live
mode must equal the contract's and the live versions a prefix of `prior_versions(main)` (canonical text); missing ones
are registered in order, lookup first [A2.2] (409 [P1]: exit 1). Other drift: exit 3, nothing written.

Catalog (60 labeled changes, 30 breaking, 30 safe). Unit M1.2b, a separate agent, not the gate builder, writes and
freezes the labels from the spec and this section before M1.2 builds the gate. It owns `tests/catalog/cases/<id>/`:
`case.yaml` (id, format avro|protobuf, label breaking|safe, expect_check, why),
`versions/` (ordered prior contract dirs), `head/`, optional `consumers.yaml`. Mix: Avro 40 (20 breaking, 20 safe,
semantic-only cases included), Protobuf 20 (10, 10); each of REG, RES, BUF, S01..S07 has >= 2 breaking and >= 1 safe
case; required: the three-version transitive case [P1.2], int to long breaking under FULL (one-way promotion [A5.4]),
delete with `reserved` safe, same-wire-type reuse, a default flip, a mixed-direction domain edit. 12 of the 60, those
kinds included, are held back in the private `ledger/catalog-holdout/`, outside the builder's view until scoring.
Scoring (`contractgate catalog <cases> --out <dir>`, run by M1.2b with the 12 copied in): per case a temporary git
repo commits each prior version in order on `main` and the head on a branch, then runs the production
`contractgate check` through `main(argv)` with the same lint, tools, registry and policy (subject `catalog-<id>`).
Predicted breaking iff exit 1; exit 2 or 3 is an error for that case. `score.json` goes to `docs/evidence/catalog/`,
never into the frozen cases, and records per case label, predicted, exit, checks run and checks fired. Pass iff
errors = false positives = false negatives = 0 and every breaking case fired its `expect_check`.

## 7. Expand and contract, v1 to v2

v2 (`contracts/wiki.recentchange/v2/`, subject `wiki.recentchange.v2`, stream rc.v2.clean, M1.8): `timestamp`
(long, seconds) is replaced by `event_ts` (long, logicalType timestamp-millis, unit ms; int milliseconds in every Python
value, interfaces section 5); `user` is renamed `editor` (["null","string"], default null, no alias). Under
FULL_TRANSITIVE against v1 the new required `event_ts` with no default fails backward resolution [A5.2], so v2 cannot
go on the v1 subject (catalog case proves it).
Translator (`wikistream translate`, consumer `translator-v2`): consumes rc.clean, maps event_ts = timestamp x 1000
(R006 guarantees seconds) and editor = user, encodes with the v2 schema id (lookup only), evaluates the v2 rules (T01
to rc.dlq, key `translator:rc.clean:<offset>`), publishes to rc.v2.clean with the root `src_offset`, `major=2`,
`translated_from=rc.clean:<offset>`, and commits in `ops.stream_commit`.
Tracking: every consumer process upserts `ops.consumer_version (consumer_id, contract, major, last_seen_at)` per commit;
external readers call `wikistream consumer-seen`. Heartbeats drive alerts only. Lander migrates by
`LANDER_STREAM=rc.v2.clean` from offset 0; the landing row shape does not change and dedup on `event_id` removes the
overlap, so the marts do not move.
Sunset: v1 `customProperties.sunsetDate` is set in the v2 PR (lint requires it when a v2 directory exists).
`wikistream sunset-check` (daily): a v1 heartbeat in the last 24 h at T-7..T-1 days sends a warn to its owner; at or
after T a page to both owners. Retirement needs every base-declared v1 consumer without `internal: true` to carry
`migrated_to: 2` in v1 `consumers.yaml`, or be removed, each by PR. `wikistream retire --major 1` refuses before T or
while one lacks it; else an info alert, and v1 goes `status: retired` by PR. It ends external v1 support only; the
internal producer -> rc.raw -> validator -> rc.clean -> translator path keeps running. Migration decode errors: 0.

## 8. Failure table

| Failure | Inject | Expect | Test |
|---|---|---|---|
| Field removed without default | PR deletes `bot` (no default) | REG false, RES error, S06; exit 1; comment lists lander, hourly-aggregate, spark-daily, wiki-trends-dashboard, translator-v2 | catalog case; demo PR (M2.2) |
| Protobuf number reuse | delete field 7, add field 7 with another type | `buf breaking` fails; fixed case with `reserved 7;` passes | catalog cases |
| Registry outage | stop the registry container while producing | producer and validator keep flowing from memory and disk cache, also across a validator restart; `register` exits 3; an unseen id stops the validator without DLQ | `tests/integration/test_registry_outage.py` |
| Semantic break (ms timestamps) | publish 2,000 records with timestamp x 1000 through the producer encoder | every one R006 in rc.dlq; window rate > 5% trips; `ops.halt` open; page alert to wiki-ingest-oncall; 0 ms records in rc.clean | `test_semantic_break_halts.py` |
| Resume after drain | 10,000 bad then 1,000 good; `resume --suppress-until 9999` | backlog drains to rc.dlq; no second halt | `test_resume_drain.py` |
| Replay after fix | 10,000 R006 records in rc.dlq; `replay --rule R006 --fix ts_ms_to_s` | 10,000 published once; untriaged = 0; mart counts rise by the hand-derived counts | `test_replay_once.py` |
| Duplicate replay | run the same replay twice; producer resend after reconnect | second run publishes 0; mart unchanged (`except all` both ways) | `test_replay_twice_noop.py`, `test_dup_event_id_once.py` |
| Validator crash mid-batch | stop after confirms, before commit; restart | up to one commit window repeated in rc.clean and rc.dlq; reconcile exit 0; mart equals a crash-free run | `test_validator_crash.py` |
| Two validators | start a second instance | advisory lock not granted: exit 4; with the lock bypassed the fenced insert gives 0 rows: exit 4 | `test_commit_fence.py` |
| Postgres down 60 s | stop the Postgres container | validator, lander, hourly stop at the next commit and retry; producer keeps writing rc.raw; registry down too (its storage), cached ids flow; after start: reconcile exit 0, mart equals | `test_postgres_outage.py` |
| Lander crash before manifest | stop after rename, before insert | orphan file ignored; offsets landed again; mart counts each event once | `test_lander_crash.py` |
| SSE cut at 15 min [wm-3] | fake SSE server closes | reconnect with Last-Event-ID; resent events counted once | `test_producer_resume.py` |

Tests: `tests/integration/` (M2.1 harness, compose stack) unless a catalog case is named.

## 9. DDL sketch (`sql/migrations/`, M1.1)

```sql
create schema ops; create schema mart;
create table ops.stream_commit (
  consumer_id text not null, stream text not null, first_offset bigint not null, last_offset bigint not null,
  n_in int not null, n_out int not null, n_dlq int not null, committed_at timestamptz not null default now(),
  primary key (consumer_id, stream, first_offset),
  check (n_in = n_out + n_dlq));  -- offsets are sparse (D-005, migration 0004): no n_in = last - first + 1
create table ops.dlq_index (
  dlq_key text primary key, stage text not null check (stage in ('producer', 'validator', 'translator')),
  input_stream text not null, input_offset bigint, src_offset bigint, rule_id text not null, schema_id int,
  failed_at timestamptz not null, triage text check (triage in ('replayed', 'discarded')), fix text,
  note text, triaged_at timestamptz);
create table ops.halt (
  halt_id bigint generated always as identity primary key, contract text not null, opened_at timestamptz not null,
  reason text not null, window_in int not null, window_dlq int not null, at_offset bigint not null,
  closed_at timestamptz, note text, suppress_until_offset bigint);
create unique index halt_one_open on ops.halt (contract) where closed_at is null;
create table ops.landing_file (
  file_id bigint generated always as identity primary key, stream text not null, first_offset bigint not null,
  last_offset bigint not null, event_hour timestamptz not null, path text not null unique, rows int not null,
  max_event_ms bigint not null, max_produced_at_ms bigint not null, unique (stream, first_offset, event_hour));
create table ops.job_watermark (job text primary key, value bigint not null);
create table ops.producer_state (source text primary key, last_event_id text not null, updated_at timestamptz not null);
create table ops.consumer_version (
  consumer_id text not null, contract text not null, major int not null, last_seen_at timestamptz not null,
  primary key (consumer_id, contract, major));
create table ops.alert (
  alert_id bigint generated always as identity primary key, at timestamptz not null, source text not null,
  check_id text not null, severity text not null check (severity in ('info', 'warn', 'page')), subject text not null,
  owner text not null, message text not null, dedup_key text not null unique);
create table ops.metric (at timestamptz not null, name text not null, labels jsonb not null, value double precision not null);
create index metric_name_at on ops.metric (name, at);
create table ops.dq_result (
  run_id uuid not null, check_id text not null, ran_at timestamptz not null,
  status text not null check (status in ('pass', 'fail', 'error')), violations int not null, sample jsonb,
  primary key (run_id, check_id));
create table mart.wiki_hourly (
  wiki text not null, hour timestamptz not null, events bigint not null, edits bigint not null,
  new_pages bigint not null, bot_events bigint not null, distinct_editors bigint not null, bytes_delta bigint not null,
  final boolean not null, revision int not null default 1, primary key (wiki, hour),
  check (extract(epoch from hour) % 3600 = 0));
create table mart.wiki_daily (
  wiki text not null, day date not null, events bigint not null, edits bigint not null, new_pages bigint not null,
  bot_events bigint not null, distinct_editors bigint not null, bytes_delta bigint not null,
  max_file_id bigint not null, revision int not null default 1, primary key (wiki, day));
```
Hourly upsert: `insert ... on conflict (wiki, hour) do update set <measures> = excluded.<measures>, final =
excluded.final, revision = t.revision + case when t.final then 1 else 0 end where (t.<measures>, t.final) is distinct
from (excluded.<measures>, excluded.final)` [pg-1, pg-2]. The CHECK uses numeric `extract` (no bigint cast, which
rounds 0.4 s away); unverified until M1.1 applies it. Pruning `ops.stream_commit` and `ops.metric` past 30 d is a
manual step noted here, not a job. Roles: `dcg_app` (ops rw, mart rw), `dcg_reader` (mart read). The registry has its
own database in the same server.

## 10. Module layout (one owner per path; builders never edit another unit's path)

| Unit | Paths |
|---|---|
| M1.1 | `compose.yaml`, `docker/`, `Makefile`, `.env.example`, `pyproject.toml` (root dependencies, entry points), `sql/migrations/`, `src/wikistream/__main__.py` (dispatch table from interfaces.md) |
| M1.2 | `src/contractgate/` except `explain.py`; `schemas/odcs-json-schema-v3.2.0-<date>.json`; `contracts/` except `*/v2/`; `tests/unit/contractgate/` except `test_explain.py`; `tests/lint_fixtures/` |
| M1.2b | `tests/catalog/cases/`; `docs/evidence/catalog/`; private `ledger/catalog-holdout/` (12 held-back cases) |
| M1.3 | `src/wikistream/{wire,rmq,schemas,rules,producer,validator,replay,reconcile,halt}.py`; `tests/fakes.py`; `tests/unit/wikistream/test_{wire,rmq,rules,validator,replay,reconcile}.py` |
| M1.4 | `src/wikistream/{lander,landing,hourly,daily_load}.py`; `spark/daily.py`; `tests/unit/wikistream/test_{lander,landing,hourly,daily_load}.py`; `tests/spark/` |
| M1.5 | `src/obskit/`; `src/wikistream/monitor.py` (Postgres poller wiring obskit checks); `tests/unit/obskit/` |
| M1.6 | `src/dqkit/`; `dq/checks/`; `tests/unit/dqkit/` |
| M1.7 | `src/contractgate/explain.py`; `tests/unit/contractgate/test_explain.py`; `tests/evals/explain/` |
| M1.8 | `src/wikistream/{translate,sunset}.py`; `contracts/wiki.recentchange/v2/`; `tests/unit/wikistream/test_{translate,sunset}.py` |

Seams: `Stream` and `SchemaCache` are the only shared classes; M1.3 lands `wire`, `rmq`, `schemas`, `rules` and their
fakes first (interfaces s5), M1.4 and M1.8 code against them. Interchange types are frozen dataclasses; gate checks are
functions returning findings, no check hierarchy. `landing.py` holds v1 and v2 maps. obskit and dqkit import neither package.

## 11. One-way doors and ADRs

ADRs 0001 compatibility mode, 0002 RabbitMQ streams, 0003 validator failure policy, 0004 Parquet landing. Also one-way:
the Confluent wire prefix, contract id `wiki-recentchange`, the landing row shape and its 35-day retention.

## 12. First slice and acceptance

Slice: 11 recorded SSE events (10 valid, 1 with timestamp x 1000) -> producer encoder -> rc.raw -> validator ->
rc.clean 10 + rc.dlq 1 -> lander -> Parquet + manifest -> hourly -> mart.wiki_hourly.
Acceptance: `wikistream reconcile --from 0 --to 11` exits 0; rc.dlq holds 1 record with `rule_id=R006`;
`select wiki, hour, events, edits, distinct_editors from mart.wiki_hourly order by wiki, hour` equals counts derived by
hand from the 10 fixture events; a second hourly run leaves `revision` at 1.

## 13. Review amendments

- Sol 1 -> s6 step 8 S01 (any domain change, either direction, breaking; safe list); ADR 0001 Consequences
- Sol 2 -> s6 step 8 S02 key order, S03 Avro logicalType, S04 Avro default; S01 covers maxLateness (R008); S05 promise-only SLAs
- Sol 3 -> s6 step 9 (base union head; whole-record rejection hits all); s6 step 2 (drop a consumer alone); s2 `fields`; consumers.yaml `namespace`
- Sol 4 -> s6 step 1 (format first); step 7 (`[FILE]`, every prior sha, `ref=`); step 4 (every prior version)
- Sol 5 -> s6 step 5 (REG authoritative), step 6 (witness per union branch and enum symbol, values compared)
- Sol 6 -> s6 Catalog (M1.2b authors and freezes, 12 held back, production `check` on temp repos, exit 2/3 = error, checks run in score.json); s10 M1.2b
- Sol 7 -> s6 step 2 (id, major, subject, format immutable), step 4 (one resolver, empty-history exit 3, bootstrap only for new dir), fetch-depth 0
- Sol 8 -> s6 Registration (sync: prefix check, in-order backfill, drift exit 3); `drift` CLI removed (interfaces s1, s2)
- Sol 9 -> interfaces s5 Stream/SchemaCache/decode behaviour; s4 steps 2, 3, 5; s7 and interfaces s5 `event_ts` int ms
- Sol 10 -> s4 DLQ writers (`<stage>:<input_stream>:<input_offset>`, root `src_offset`, publish, index, commit); s4 reconcile (validator rows only); s9 dlq_index
- Sol 11 -> interfaces s1 (`main(argv) -> int`), s6 gate-report.json schema; s6 step 10 (explain sidecar, M2.2 posts both)
- Sol 12 -> s7 Retirement (`migrated_to: 2` by PR, heartbeats alert only, internal path stays); consumers.yaml translator-v2 `internal: true`
- Sol cut list -> s10 shared seams (Stream, SchemaCache only); s4 step 7 breaker in `validator.py`; s5 hourly in `hourly.py`; drift in register
- Neon 1 -> s4 step 7 (suppressed offsets never enter the window; straddling batch split); s8 row "Resume after drain"; ADR 0003
- Neon 2 -> interfaces s5 `tail_offset`, `read_range [start, end)`; s4 reconcile (rows clamped to [A, B)); s4 resume `tail`
- Neon 3 -> s4 DLQ writers (all index); s4 Replay (in-memory `dlq_key` dedup; T01 to rc.v2.clean)
- Neon 4 -> s5 Lander (fenced `ops.stream_commit` per flush, exit 4); s5 Daily (`file-<max_file_id>/`, stale load refused); ADR 0004
- Neon 5 -> s5 Reconciliation (hourly watermark guard, full outer join); s5 Hourly and Daily (lowest `src_offset`; vanished rows deleted)
- Neon 6 -> s6 step 8 S01 (removing or widening a rule breaking), S07 (named S10 in the review), step 4 (mode from base); step 2 lint; consumers.yaml
- Neon 7 -> s4 step 6 and Halt (`ops.halt` in the commit transaction); s3 advisory lock; s8 "Two validators"
- Neon 8 -> s4 step 6 and s5 Lander (`ops.metric` per commit); s10 M1.5 monitor polls Postgres; consumers.yaml freshness-monitor
- Neon 9 -> s4 step 3 (`/subjects` check, D02); s6 steps 6 and 7 (= Sol 5, `ref=`, shallow exit 3); s4 Producer and interfaces s5 `publish_batch`
- Neon 10 -> s5 Hourly (least(max_event_ms, max_produced_at_ms); revision only on final rows; cadence in M3.1); s9 `mart.wiki_daily.revision`
- Neon 11 -> s9 numeric modulo CHECK; s6 step 1 (dispatch on schemaFile); s6 step 8 S05 (timeOfAvailability, dlqTriage)
- Neon cut list -> s9 (no `sha256`, `min_event_ms`, pruning a note); s3/s10 monitor reads Postgres; `drift` removed

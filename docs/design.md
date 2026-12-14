# DE-08 design: data contract gate on Wikimedia recentchange

Status: proposed (run 2026-12-14-M0.3, data-architect). Reviewers: data-reviewer + Sol. ADRs 0001-0004 are proposed.
Citations: `[wm-5]`, `[A2.4]`, `[rmq-3]`, ... are cards in `docs/sources/*.md`; `[P1.1]` is probe P1 finding 1 in
`docs/evidence/m0-probes.md`. "unverified" marks a tool fact with no card or probe; its owner unit proves it with a test.
"est" marks a number with no measurement; M3.1 replaces it with a measured value.
Interfaces (CLI, env, signatures, headers): `docs/interfaces.md`. First contract: `contracts/wiki.recentchange/v1/`.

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

Sizing (est): Avro body 30 B measured for a short fixture record (scratch run); real records with title and user
about 120 B, plus about 100 B of headers. 50/s x 220 B x 86,400 = 0.95 GB/day per stream; 7 d = 6.7 GB for rc.raw,
same for rc.clean. Landing Parquet without title, editor hashed: about 40 B/row, 4.3 M rows/day = 0.17 GB/day,
35 d = 6 GB. At 10x: 9.5 GB/day per stream; the 10 GB byte cap per stream (section 3) then holds about 1 day, so
10x needs a disk or retention decision (ADR 0002 reverse trigger). Marts: about 900 wikis x 24 h = 22k hourly
rows/day (est), 8 M rows in 1 year; daily 330k rows/year.

## 2. Contract v1 (`contracts/wiki.recentchange/v1/`)

ODCS v3.2.0 [A8.1], id `wiki-recentchange` (a StableId may not contain `.`; checked against the pinned JSON Schema,
0 errors in a scratch validation). Owner: team `wiki-ingest`, on-call `wiki-ingest-oncall` [A8.7].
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
the same way. R008 bounds lateness to 24 h, which makes hourly and daily totals converge (section 5).
System rule ids (not in the contract): P01 producer cannot map the SSE JSON, D01 bad magic byte or short payload,
D02 schema id unknown or not under the contract subject (registry answered 404), D03 Avro decode error,
T01 translator output fails the v2 contract.
SLAs (`slaProperties` [A8.6]): latency 5 m, allowedLateness 10 m, maxLateness 24 h, timeOfAvailability H+75m,
maxViolationRate 5% (halt), warnViolationRate 0.1%, retention 7 d, dlqTriage 1 d.
Consumers (`consumers.yaml`): lander, hourly-aggregate, spark-daily, freshness-monitor, wiki-trends-dashboard,
each with owner, contact, stream or table read, and the fields read. The gate intersects findings with `fields`.

## 3. Streams

All are RabbitMQ streams (`x-queue-type=stream` [rmq-1]), single node, one ordering domain each.

| Stream | Retention [rmq-2] | Writer | Readers | Body |
|---|---|---|---|---|
| rc.raw | x-max-age 7D, x-max-length-bytes 10 GB | producer | validator | Confluent wire: byte 0, 4-byte big-endian id, Avro binary [A4.1, A4.2] |
| rc.clean | 7D, 10 GB | validator, replay | lander, translator, freshness-monitor, reconcile | original rc.raw bytes, unchanged |
| rc.dlq | 14D, 2 GB | validator, producer (P01), translator (T01) | replay, reconcile | original bytes (raw JSON for P01) |
| rc.v2.clean | 7D, 10 GB | translator | lander after migration | v2 wire bytes |

Retention check (streaming rule 12): detection 24 h (DLQ age alert) + fix 3 d (weekend) + catch-up (10k replay at
>= 1k/s est = 10 s) = about 4 d < 7 d. Headers per stream: `docs/interfaces.md` section 4. Every delivery carries
its own `x-stream-offset` header [P2.1]; the validator copies it into `src_offset`.
Ordering promise: rc.clean holds non-replayed records in rc.raw offset order (one validator, one publishing channel,
batches published in order). Replayed records carry `replay=1` and an older `src_offset`. A crash can repeat up to one
commit window (1 s) of records; readers dedup on `event_id`. No reader keeps per-key state, so key order is not promised.
Consumers set a prefetch and ack manually [P2.3, rmq-3]; acks are credit only, the stored offset lives in Postgres.

## 4. Producer and validator

Producer: SSE from `https://stream.wikimedia.org/v2/stream/recentchange` [wm-1] with a User-Agent from `WIKI_UA`
[wm-4]; reconnect on the 15-minute server cut [wm-3] with `Last-Event-ID` [wm-2] stored in `ops.producer_state` once
per second. SSE ids are timestamps [wm-2], so a resume can resend events; downstream dedup on `event_id` absorbs them.
Schema id comes from a lookup `POST /subjects/{subject}` [A2.2] at start, cached on disk; no registration code exists.
Publish to rc.raw in batches of 100 messages or 100 ms with publisher confirms [rmq-6, pika-2].

Validator loop (one process, one consumer, pika 1.5.1 BlockingConnection behind `wikistream.rmq` [pika-4]; it is
deprecated [P2.4], so the move to `pika.Connection` touches one module):
1. Start: refuse to consume while `ops.halt` has an open row for the contract. Next offset =
   `max(last_offset) + 1` from `ops.stream_commit` (0 on first start); consume rc.raw with numeric
   `x-stream-offset` [P2.2, rmq-4], `basic_qos(prefetch_count=2000)` [P2.3].
2. Batch: up to 1,000 deliveries or 10 ms after the first one, whichever comes first.
3. Decode: split wire bytes (D01); schema by id from a memory dict, then `SCHEMA_CACHE_DIR/{id}.avsc`, then
   `GET /schemas/ids/{id}` [A2.2]. Not found (40403 family, exact status unverified [A2.6]): D02 to DLQ. Registry unreachable: transient, stop and retry with backoff
   1..60 s, no ack, no DLQ (streaming rule 5). Decode with writer = cached schema, reader = contract `schema.avsc`
   [A5.2, A6.3]; any decode exception: D03 (exception type unverified [A6.4]).
4. Rules: decoded rows into one `pyarrow` table; each contract rule is one compute expression giving a boolean column;
   a row's verdict is its first failing rule in id order (pyarrow compute API unverified, proved by M1.3 tests).
5. Publish: DLQ records, then clean records, each with confirms. Then `basic_ack(multiple=True)` on the batch.
6. Commit every 1 s or 10,000 records, one Postgres transaction: insert into `ops.stream_commit` fenced on
   `first_offset = previous last_offset + 1` (0 rows means another validator moved on: exit 4); insert
   `ops.dlq_index` rows `on conflict do nothing`; upsert `ops.consumer_version`.
7. Breaker: per batch add (now, n_in, n_dlq) to a 300 s window. Trip when window n_in >= 500 and n_dlq / n_in >
   maxViolationRate (5%) and the offset is past `ops.halt.suppress_until_offset` of the last closed halt.

Halt means: finish the batch (publish, confirm, commit); insert `ops.halt` (rate, counts, offset); obskit page alert
to the contract owner; cancel the consumer and wait, checking `ops.halt` every 30 s. rc.raw keeps filling, nothing is
dropped. `wikistream resume --suppress-until <offset|tail>` closes the halt; records up to that offset still go to the
DLQ one by one, but do not trip the breaker again, so the broken backlog drains to rc.dlq for replay.

DLQ record: body = original bytes; headers `dlq_key` (`rc.raw:<offset>`, or `sse:<meta.id>` for P01), `src_stream`,
`src_offset`, `schema_id` (-1 if unreadable), `rule_id`, `error` (<= 500 chars), `event_id`, `produced_at_ms`,
`failed_at_ms`, `contract`, `major`, `validator` (git sha). Single stream, so no partition field.

Replay: `wikistream replay --rule R006 --fix ts_ms_to_s --limit 10000` reads rc.dlq from `first`, keeps records whose
`dlq_key` is untriaged in `ops.dlq_index`, applies the named fix (one entry today: timestamp // 1000 when >= 1e11),
re-validates with the same rules, re-encodes with the same schema id, publishes to rc.clean with `replay=1` and the
original `src_offset`, then marks the batch `replayed` in one transaction. A crash between publish and mark repeats
the publish; the dedup on `event_id` absorbs it. A second run finds nothing untriaged and publishes 0. Records that
still fail stay untriaged and are listed. `--discard --note` marks without publishing.

Proof that every input is delivered or in the DLQ, `wikistream reconcile --from A --to B` (exit 0 or 1):
C = set of `src_offset` in rc.clean with `replay=0`, D = set in rc.dlq with `src_stream=rc.raw`.
Pass iff C union D = [A, B), C intersect D is empty, `ops.stream_commit` rows cover [A, B) contiguously with
sum(n_in) = B - A, and per row n_in = n_out + n_dlq (also a CHECK constraint). Offsets contiguous per message is
measured for 5 messages [P2]; the CHECK fails loud if it is not true at scale.

## 5. Landing and aggregation write path

Lander: consumes rc.clean (later rc.v2.clean, env `LANDER_STREAM`); flush every 60 s or 50,000 records. Each record
maps to one landing row: `src_offset, event_id, wiki, type, namespace, editor_key, bot, minor, event_ts_ms,
length_old, length_new, produced_at_ms`; `editor_key` = first 16 bytes of sha256(`DCG_EDITOR_SALT` + user), null when
user is null. A flush writes one file per event hour:
`$LANDING_DIR/wiki-recentchange/event_date=YYYY-MM-DD/hour=HH/{stream}-{first:015d}-{last:015d}.parquet`
(first and last = the flush's stream offsets), written to `.tmp` then renamed, then one transaction inserts all
`ops.landing_file` rows of the flush, then the batch is acked. Lander offset = `max(last_offset) + 1` in
`ops.landing_file` for the stream: the manifest is the commit record. Readers list files from the manifest only, so a
file renamed before a crash and never committed is ignored; the next flush covers the same offsets again.

Hourly aggregate (`wikistream hourly`, loop every 60 s, last-done watermark `ops.job_watermark['hourly']` = max
file_id done): touched hours = event hours of new files, plus hours whose final flag flips. Event watermark = max
`max_event_ms` over the manifest; hour H is final when watermark - 10 min >= H + 1 h. Each touched hour is rebuilt
in full from its manifest files: dedup on `event_id`, group by wiki: events, edits (type=edit), new_pages (type=new),
bot_events, distinct_editors (count distinct editor_key), bytes_delta (sum coalesce(length_new,0) -
coalesce(length_old,0)). One transaction upserts all rows on (wiki, hour) and moves the watermark. The update runs only
when values differ and adds 1 to `revision`. No `now()` in the logic; event time decides the hour.

Daily (`make daily DAY=D`, Spark on demand, allowed once the event watermark passes D + 2 days 01:00): 
`wikistream daily-inputs --day D` writes the manifest file list and max file_id; `spark/daily.py` reads exactly those
files [sp-2], session time zone UTC [sp-6], dedups `event_id`, groups by wiki with `count_distinct(editor_key)`
(exactness not stated in the docs [sp-7]: a test compares it with a Python set on a fixture), and writes Parquet to
`$LANDING_DIR/_daily/day=D/` (overwrite is not atomic [sp-5], so the loader runs only after spark-submit exits 0);
`wikistream load-daily --day D` deletes and inserts day D in one transaction with `max_file_id`. Spark never writes to
Postgres, so no JDBC driver is needed [sp-4 unverified coordinate].

Reconciliation (dqkit `dq/checks/hourly_vs_daily.error.sql`): for each (wiki, day) in mart.wiki_daily whose
`max_file_id` >= the newest manifest file of that day: events, edits, new_pages, bot_events and bytes_delta equal the
sum of the 24 hourly rows exactly (integers); distinct_editors lies in [max hourly, sum hourly]. Days with a newer
manifest file are reported by `daily_stale.warn.sql` and rerun.

Mart promise: grain (wiki, hour UTC) and (wiki, day UTC), enforced by primary keys. Additive: events, edits,
new_pages, bot_events, bytes_delta. Non-additive: distinct_editors. Restatement: in place, each change adds 1 to
`revision`; a late row (<= 24 h by R008) or a DLQ replay (<= 14 d) restates a final hour. As-of query: the current
row. As-reported at close: not kept (no snapshot table); open question for the lead.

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

Steps, in order; a step's findings feed the report; infrastructure errors stop with exit 3 (fail closed):
1. Lint every `contracts/*/v*/contract.yaml`: pinned ODCS JSON Schema dated snapshot [A8.2]; unique rule ids; field
   list equals `schema.avsc` fields; `schema.avsc` parses; every consumer field exists; `customProperties` has
   registrySubject and compatibility. 20 malformed fixtures must all fail (expected result 3).
2. Changed contracts: `git diff --name-only base...head -- contracts/`.
3. Prior versions: `git log --reverse --format=%H <base> -- <dir>/schema.avsc` then `git show <sha>:<path>`. Git on
   main is the record of registered versions. In CI the registry is an empty service container, so the gate sets
   `PUT /config/{subject}` FULL_TRANSITIVE [A2.5] (global default is NONE [P1.3]) and registers the prior versions in
   order into that throwaway registry. Locally, `contractgate drift` compares registry versions with the git list.
4. REG: `POST /compatibility/subjects/{subject}/versions?verbose=true` (all versions, never `/latest` [P1.1]);
   `is_compatible=false` is breaking; verbose messages name the field (`b at /fields/1` [P1]).
5. RES: fastavro resolution in both directions against every prior version: two generated records per writer
   (all null branches, all non-null branches), written with one schema and read with the other [A5, A6.2, A6.3].
6. BUF: for a contract with `schema.proto`: `buf breaking <dir> --against '.git#branch=<base>,subdir=<dir>'` [A7.1]
   (`subdir` key unverified) with `breaking.use: [WIRE]` [A7.2, A7.3]; number reuse fails, `reserved 7;` fixes it [A7.4].
7. Semantic diff of base and head `contract.yaml`:
   S01 in_set value removed: breaking. S02 in_set value added: breaking if a consumer reads the field.
   S03 nullability tightened (required false to true, null branch removed): breaking.
   S04 nullability loosened: breaking if a consumer reads the field. S05 primary key set changed: breaking.
   S06 unit or logicalType changed: breaking. S07 rule tightened (range or length narrowed, regex changed, new error
   rule): breaking; widened or removed: safe. S08 SLA loosened (latency, lateness, null-rate limit or violation rate
   up, retention down): breaking; tightened: safe. S09 field removed or renamed that a consumer reads: breaking even
   when the Avro default makes it schema-compatible. Doc, description, tag and owner-member edits: no finding.
8. Affected consumers: `consumers.yaml` entries on the same major whose `fields` meet the finding's field; a finding
   with no field (key change, unparsed registry message) affects every consumer.
9. Report: `gate-report.json` and `gate-comment.md` (verdict, findings table: check, rule, field, old, new, why;
   affected consumers: id, owner, contact, fields hit; the required path: v2 by expand and contract). The workflow
   (M2.2) posts or edits the PR comment found by the marker `<!-- contract-gate -->`. `contractgate explain` (M1.7)
   appends an advisory section; it never changes the exit code.
10. Exit: 0 pass, 1 breaking, 2 lint or invalid contract, 3 infrastructure. On `main` only, after exit 0,
   `contractgate register` looks the schema up first [A2.2] and registers only if absent; 409 means incompatible
   [P1] and exits 1. Producers hold no registration code.

Catalog: `tests/catalog/cases/<id>/` with `case.yaml` (id, format avro|protobuf, label breaking|safe, expect_check
REG|RES|BUF|S01..S09, why), `base/` (one or more ordered versions, contract.yaml optional), `head/`, optional
`consumers.yaml`. 60 cases: Avro 40 (20 breaking, 20 safe, semantic-only cases included), Protobuf 20 (10, 10).
Required: each check has >= 2 breaking and >= 1 safe case; the three-version transitive case of [P1.2]; int to long
labelled breaking under FULL (promotion is one-way [A5.4]); delete with `reserved` labelled safe. Scoring:
`contractgate catalog tests/catalog` runs steps 3-8 per case on subject `catalog-<id>`; predicted breaking iff any
breaking finding; prints the confusion matrix and one line per case into `tests/catalog/score.json`; exit 0 iff
false positives = false negatives = 0 and every breaking case fired its `expect_check`.

## 7. Expand and contract, v1 to v2

v2 (`contracts/wiki.recentchange/v2/`, subject `wiki.recentchange.v2`, stream rc.v2.clean, M1.8): `timestamp`
(long, seconds) is replaced by `event_ts` (long, logicalType timestamp-millis, unit ms; logical types have no card yet, unverified); `user` is renamed `editor`
(["null","string"], default null, no alias). Under FULL_TRANSITIVE against v1 the new required `event_ts` with no
default fails backward resolution [A5.2], so v2 cannot go on the v1 subject (catalog case proves it).
Translator (`wikistream translate`): consumes rc.clean, maps event_ts = timestamp x 1000 (R006 guarantees seconds) and
editor = user, encodes with the v2 schema id (lookup only), evaluates the v2 rules (T01 to rc.dlq), publishes to
rc.v2.clean with copied `src_offset`, `major=2`, `translated_from=rc.clean:<offset>`; commits in
`ops.stream_commit` as consumer `translator-v2`.
Tracking: every consumer upserts `ops.consumer_version (consumer_id, contract, major, last_seen_at)` on each commit;
external readers call `wikistream consumer-seen --id <id> --major <n>`. A consumer has migrated when it reported
major 2 and no major 1 in the last 24 h. Lander migrates by `LANDER_STREAM=rc.v2.clean` starting at `first`; the
landing row shape does not change, and dedup on `event_id` removes the overlap, so the marts do not move.
Sunset: v1 `customProperties.sunsetDate` is set in the v2 PR (lint requires it when a v2 directory exists).
`wikistream sunset-check` (daily): a v1 consumer seen in the last 24 h at T-7..T-1 days gets a warn alert to its
owner; at or after T a page to both owners. `wikistream retire --major 1` refuses before T or while any v1 consumer
was seen in 24 h; otherwise it marks v1 retired in `ops.alert` (info) and the v1 contract goes `status: retired` by PR.
Consumer errors during migration (decode failures per consumer in `ops.metric`) must sum to 0.

## 8. Failure table

| Failure | Inject | Expect | Test |
|---|---|---|---|
| Field removed without default | PR deletes `bot` (no default) | REG false, RES error, S09; exit 1; comment lists lander, hourly-aggregate, spark-daily, wiki-trends-dashboard | catalog `a-b-01`; demo PR (M2.2) |
| Protobuf number reuse | delete field 7, add field 7 with another type | `buf breaking` fails; fixed case with `reserved 7;` passes | catalog `p-b-01`, `p-s-01` |
| Registry outage | stop the registry container while producing | producer and validator keep flowing from memory and disk cache, also across a validator restart; `register` exits 3; an unseen id stops the validator without DLQ | `tests/integration/test_registry_outage.py` |
| Semantic break (ms timestamps) | publish 2,000 records with timestamp x 1000 through the producer encoder | every one R006 in rc.dlq; window rate > 5% trips; `ops.halt` open; page alert to wiki-ingest-oncall; 0 ms records in rc.clean | `test_semantic_break_halts.py` |
| Replay after fix | 10,000 R006 records in rc.dlq; `replay --rule R006 --fix ts_ms_to_s` | 10,000 published once; untriaged = 0; mart counts rise by the hand-derived counts | `test_replay_once.py` |
| Duplicate replay | run the same replay twice; producer resend after reconnect | second run publishes 0; mart unchanged (`except all` both ways) | `test_replay_twice_noop.py`, `test_dup_event_id_once.py` |
| Validator crash mid-batch | stop after confirms, before commit; restart | up to one commit window repeated in rc.clean and rc.dlq; reconcile exit 0; mart equals a crash-free run | `test_validator_crash.py` |
| Two validators | start a second instance | the later commit inserts 0 rows; it exits 4 | `test_commit_fence.py` |
| Postgres down 60 s | stop the Postgres container | validator, lander, hourly stop at the next commit and retry; producer keeps writing rc.raw; registry down too (its storage), cached ids flow; after start: reconcile exit 0, mart equals | `test_postgres_outage.py` |
| Lander crash before manifest | stop after rename, before insert | orphan file ignored; offsets landed again; mart counts each event once | `test_lander_crash.py` |
| SSE cut at 15 min [wm-3] | fake SSE server closes | reconnect with Last-Event-ID; resent events counted once | `test_producer_resume.py` |

Tests live under `tests/integration/` (M2.1 harness) unless a catalog id is named. Each runs against the compose stack.

## 9. DDL sketch (`sql/migrations/`, M1.1)

```sql
create schema ops;
create schema mart;
create table ops.stream_commit (
  consumer_id text not null, stream text not null, first_offset bigint not null, last_offset bigint not null,
  n_in int not null, n_out int not null, n_dlq int not null, committed_at timestamptz not null default now(),
  primary key (consumer_id, stream, first_offset),
  check (n_in = last_offset - first_offset + 1), check (n_in = n_out + n_dlq));
create table ops.dlq_index (
  dlq_key text primary key, src_stream text not null, src_offset bigint, rule_id text not null, schema_id int,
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
  min_event_ms bigint not null, max_event_ms bigint not null, sha256 text not null,
  unique (stream, first_offset, event_hour));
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
  check (extract(epoch from hour)::bigint % 3600 = 0));
create table mart.wiki_daily (
  wiki text not null, day date not null, events bigint not null, edits bigint not null, new_pages bigint not null,
  bot_events bigint not null, distinct_editors bigint not null, bytes_delta bigint not null,
  max_file_id bigint not null, primary key (wiki, day));
```
Hourly upsert: `insert ... on conflict (wiki, hour) do update set <measures> = excluded.<measures>, final =
excluded.final, revision = t.revision + 1 where (t.<measures>, t.final) is distinct from (excluded.<measures>,
excluded.final)` [pg-1, pg-2]. The `extract(epoch ...)` CHECK is unverified until M1.1 applies it. Retention jobs: `ops.stream_commit` and `ops.metric` older than 30 d deleted, the
newest stream_commit row per consumer kept. Roles: `dcg_app` (ops rw, mart rw), `dcg_reader` (mart read). The
registry has its own database in the same server.

## 10. Module layout (one owner per path; builders never edit another unit's path)

| Unit | Paths |
|---|---|
| M1.1 | `compose.yaml`, `docker/`, `Makefile`, `.env.example`, `pyproject.toml`, `sql/migrations/`, `src/wikistream/__main__.py` (dispatch table from interfaces.md) |
| M1.2 | `src/contractgate/` except `explain.py`; `schemas/odcs-json-schema-v3.2.0-<date>.json`; `contracts/` except `*/v2/`; `tests/unit/contractgate/`, `tests/catalog/`, `tests/lint_fixtures/` |
| M1.3 | `src/wikistream/{wire,rmq,schemas,rules,producer,validator,breaker,replay,reconcile,halt}.py`; `tests/fakes.py`; `tests/unit/wikistream/test_{wire,rules,validator,breaker,replay,reconcile}.py` |
| M1.4 | `src/wikistream/{lander,landing,hourly,daily_load}.py`; `spark/daily.py`; `tests/unit/wikistream/test_{lander,landing,hourly,daily_load}.py`; `tests/spark/` |
| M1.5 | `src/obskit/`; `src/wikistream/monitor.py` (project wiring of obskit checks); `tests/unit/obskit/` |
| M1.6 | `src/dqkit/`; `dq/checks/`; `tests/unit/dqkit/` |
| M1.7 | `src/contractgate/explain.py`; `tests/unit/contractgate/test_explain.py`; `tests/evals/explain/` |
| M1.8 | `src/wikistream/{translate,sunset}.py`; `contracts/wiki.recentchange/v2/`; `tests/unit/wikistream/test_{translate,sunset}.py` |

Shared seams: M1.4 and M1.8 import `wire`, `rmq`, `schemas`, `rules` from M1.3 and code against the signatures in
`docs/interfaces.md` with `tests/fakes.py`; M1.3 lands those four modules first. `landing.py` (M1.4) holds both the v1
and v2 landing maps, since v2 is fixed here. obskit and dqkit import nothing from contractgate or wikistream.

## 11. One-way doors and ADRs

ADR 0001 compatibility mode per subject; ADR 0002 RabbitMQ streams over Kafka; ADR 0003 validator failure policy;
ADR 0004 Parquet landing with a manifest. Also one-way: the wire format (Confluent prefix), the contract id
`wiki-recentchange`, the landing row shape, and the 35-day landing retention (marts older than that cannot be rebuilt).

## 12. First slice and acceptance

Slice: 11 recorded SSE events (10 valid, 1 with timestamp x 1000) -> producer encoder -> rc.raw -> validator ->
rc.clean 10 + rc.dlq 1 -> lander -> Parquet + manifest -> hourly -> mart.wiki_hourly.
Acceptance: `wikistream reconcile --from 0 --to 11` exits 0; rc.dlq holds 1 record with `rule_id=R006`;
`select wiki, hour, events, edits, distinct_editors from mart.wiki_hourly order by wiki, hour` equals counts derived by
hand from the 10 fixture events; a second hourly run leaves `revision` at 1.

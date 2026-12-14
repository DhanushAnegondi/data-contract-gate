# data-contract-gate

[![ci](https://github.com/DhanushAnegondi/data-contract-gate/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/DhanushAnegondi/data-contract-gate/actions/workflows/ci.yml)

A data contract says what a dataset looks like and what its owner promises. This project enforces one contract at two
points. In CI, a gate checks each proposed contract change, and a breaking change fails the required check on `main`
([PR #1](https://github.com/DhanushAnegondi/data-contract-gate/pull/1)). At run time,
the producer puts Wikimedia `recentchange` events in `rc.raw`. The validator checks that stream against the contract and
sends rejected records to a dead-letter stream for inspection. Clean records land as Parquet files and become hourly and
daily marts in Postgres: tables of counts per wiki and period. The stack is RabbitMQ 4 streams, Apicurio Registry 3,
Postgres 17 and Spark 4, all in Docker on one host ([design](docs/design.md#4-producer-and-validator),
[compose.yaml](compose.yaml)). The producer reads Server-Sent Events (SSE) and encodes each event as Avro, a
schema-defined binary format. A 5-byte header carries the registry's schema ID.

![Animated data flow in 6 steps: one edit on commonswiki arrives as 588 bytes of SSE JSON; the producer builds an Avro record of 156 bytes; five header bytes 00 00 00 03 72 name schema id 882 and the wire message is 161 bytes; the validator passes rules R001 to R010; the lander writes one Parquet row with a salted editor_key; the hourly job adds one event and bytes_delta -4 to mart.wiki_hourly](docs/demo/dataflow.gif)

One edit from the stream to a mart row. Every value is from [record-journey.json](docs/figures/record-journey.json) (a
fixture edit). Source: [dataflow.html](docs/demo/dataflow.html); a click-through version is
[whiteboard.html](docs/demo/whiteboard.html) (open it from a clone; GitHub does not render it).

## Quick start

You need Docker with Compose v2, GNU make, [uv](https://docs.astral.sh/uv/), git and Node (for `npx`). These commands
install the locked environment, start Postgres and the schema registry, run the lint and unit tests, and run the gate
on the 12 held-back catalog cases.

```bash
git clone https://github.com/DhanushAnegondi/data-contract-gate && cd data-contract-gate
uv sync --locked
cp .env.example .env
docker compose up -d --wait postgres registry
make check
uv run python -m contractgate catalog tests/catalog/heldback --out /tmp/dcg-catalog
```

The last command prints one gate result per case, for example `contractgate check: breaking, 4 findings, exit 1`, and
then the score: `{'tp': 6, 'tn': 6, 'fp': 0, 'fn': 0, 'errors': 0}`. The result of each case is in
`/tmp/dcg-catalog/score.json`. To run the live pipeline, see [Run it](#run-it).

## At a glance

Main live window: 2026-12-14, 2 h 15 min, one host, 8 logical cores, 16 GB of RAM. Some rows come from drills, a labeled
catalog or a synthetic benchmark. Each row links to its capture or report ([index](docs/evidence/live/SUMMARY.md)).

| Claim | Number | Evidence |
|---|---|---|
| Every checked raw offset had one outcome in the live reconciliation | 265,403 read = 265,397 clean + 6 dead letters; 0 missing; exit 0 | [reconcile.txt](docs/evidence/live/reconcile.txt) |
| Removing `bot` fails the gate and names affected consumers | exit 1; findings REG (registry compatibility), RES (sample records resolved across versions), S06 (removed field that a consumer reads); 6 consumers named | [drill-field-removed.txt](docs/evidence/live/drill-field-removed.txt) |
| Reusing a Protobuf field number fails; reserving the old name and number and using a fresh number passes | exit 1, then exit 0 | [drill-proto-number-reuse.txt](docs/evidence/live/drill-proto-number-reuse.txt) |
| The gate scores labeled schema changes | development set 60 cases: 30 of 30 breaking caught, 30 of 30 safe passed; held-back set 12 cases: 6 of 6 and 6 of 6; 0 false passes, 0 false blocks | [catalog README](docs/evidence/catalog/README.md) |
| Gate wall time for the two-commit `bot` removal, live pipeline running | 0.447 / 0.484 / 0.504 s (min / median / max of 5) | [gate-timing.txt](docs/evidence/live/gate-timing.txt) |
| An independent recompute matches the hourly mart | 399 of 399 (wiki, hour) rows equal on all 6 measures; 0 mismatches | [recompute.md](docs/evidence/live/recompute.md) |
| Cached schemas let validation continue during the tested registry outage | 107 live records committed during a 3.2 s stop; an uncached schema lookup failed with `RegistryUnavailable` | [drill-registry-outage.txt](docs/evidence/live/drill-registry-outage.txt) |
| A semantic break is caught by the validator | 1,224 R006 dead letters; the validator paused and recorded a page-severity alert for the contract owner | [drill-semantic-break.txt](docs/evidence/live/drill-semantic-break.txt) |
| Repeating a completed replay publishes nothing | 10,000 published; a second run publishes 0 | [drill-replay-10k.txt](docs/evidence/live/drill-replay-10k.txt) |
| The translator populates the parallel v2 stream | 276,000 records on `rc.v2.clean`, 0 translator dead letters; v1 retirement not reached | [drill-expand-contract.txt](docs/evidence/live/drill-expand-contract.txt) |
| No raw editor names found in the scanned Postgres values or landing files | 0 hits in 85,377 Postgres text values and 142 Parquet files | [pii-check.txt](docs/evidence/live/pii-check.txt) |
| Quality checks | 7 of 7 pass, in the app image and on the host | [dq.txt](docs/evidence/live/dq.txt) |
| Validator throughput with 1% bad records | median about 8,000 records/s (6 runs, 4,396 to 9,689); below the 50,000 target | [perf-validator.md](docs/evidence/perf-validator.md), [SUMMARY.md](docs/evidence/live/SUMMARY.md) |

## Demo

![Terminal replay of scripts/demo.sh: a breaking change blocked with gate exit 1 and six consumers named, a fixed change passing with exit 0; validator counts; reconcile over the newest 20,000 offsets with 0 missing; the top 5 wikis of the 04:00 UTC hour; dqkit with 7 passing checks and exit 0; obskit with 0 open alerts; DEMO OK](docs/demo/demo.gif)

The same gate on a real pull request: [PR #1](https://github.com/DhanushAnegondi/data-contract-gate/pull/1) adds `server_name` to the v1 contract as a required field
with no default. Old records have no `server_name`, so the gate fails with REG and RES and comments on the PR
([run](https://github.com/DhanushAnegondi/data-contract-gate/actions/runs/49334856443)). The unit tests fail too, because the producer does not fill the field. The second
commit makes the field optional with a null default. The gate then passes, the comment updates to `pass (exit 0)`, and
every check is green ([run](https://github.com/DhanushAnegondi/data-contract-gate/actions/runs/49335310845)). The PR stays open as a demo.

The GIF replays the saved run [transcript.md](docs/demo/transcript.md) (2026-12-14, revision `bfee720`). Its timing is
re-timed so each step can be read; the real run took 6 s. Nothing was re-run to make the GIF. Renderer:
[render_terminal.py](docs/demo/src/render_terminal.py).

[scripts/demo.sh](scripts/demo.sh) (`make demo`) runs on the live stack. It writes quality-check results to Postgres and
uses temporary schema subjects in the configured registry. It exits non-zero if any step fails. The gate steps build a
throwaway git repository, so your clone stays clean.

| Step | What the run shows |
|---|---|
| 1. Gate | A change that drops field `bot` exits 1 with findings REG (registry compatibility), RES (sample-record resolution) and S06 (a removed field that a consumer reads), and names 6 consumers. A change that adds an optional field exits 0 |
| 2. Counts | The validator's commit table: records read, clean, dead-lettered |
| 3. Reconcile | The newest 20,000 `rc.raw` offsets: 20,000 read, 20,000 clean, 0 dead letters, nothing missing, exit 0 |
| 4. Mart | The top 5 wikis of the newest final hour, 04:00 UTC: commonswiki 42,645 events, wikidatawiki 23,953, enwiki 14,171, zhwiktionary 4,606, mgwiktionary 4,127 |
| 5. dqkit | 7 checks, 0 violations each, exit 0 |
| 6. obskit | 0 open alerts; the alert table holds 3 closed alerts |

## How it works

![As-built stack: Wikimedia EventStreams SSE feeds the producer, which writes Avro with a schema id to the rc.raw stream; the validator reads rc.raw and writes rc.clean and rc.dlq; a translator writes rc.v2.clean; the lander writes Parquet files and a manifest; the hourly job writes the hourly mart in Postgres 17; a Spark daily job writes daily Parquet, and a Python loader (load-daily) upserts it into the daily mart; obskit and dqkit write ops.alert and ops.dq_result; GitHub Actions runs the contract gate against a throwaway Apicurio registry; Claude explain is an optional advisory note](docs/figures/stack.png)

The stack as built: the services in [compose.yaml](compose.yaml), the translator and monitor that ran as host processes
([run-snapshots.txt](docs/evidence/live/run-snapshots.txt)), and the workflow in [ci.yml](.github/workflows/ci.yml).
The path in the middle is the data. The bottom is CI. Source: [stack.html](docs/figures/stack.html).

![Contract gate for one pull request: lint, history, compatibility and semantic rules, then an exit code; the example drops field bot and exits 1 naming 6 consumers](docs/figures/gate-flow.png)

The gate lints all head contracts and checks changed contracts against the history of their schema subjects. For Avro,
it checks the applicable prior versions in the registry and tests sample records in both directions. It also applies
seven project rules for changes such as consumer field removal, data units and service promises. It ends with one exit
code. Example: [drill-field-removed.txt](docs/evidence/live/drill-field-removed.txt).

![Validator split: a live run read 265,403 records, 265,397 went to rc.clean and 6 to rc.dlq (rule R008); a drill with timestamps in milliseconds sent 1,224 to rc.dlq with rule R006; the validator paused and recorded a page-severity alert](docs/figures/validator-split.png)

The validator splits the stream. A record that breaks a rule goes to `rc.dlq` with the id of the first failing rule.
When the failure rate crosses the contract limit, the validator pauses and records a page-severity alert for the owner.
While it is paused, it posts the page to the webhook every 30 s when one is configured, so a failed delivery is sent
again. In the live run 6 of 265,403 records failed, all by rule R008 (event time
more than 86,400 s before the producer time).

![Commits and reconciliation: the validator reads rc.raw offsets and waits for broker confirmation separately for each nonempty batch of dead letters and clean records, then commits progress in ops.stream_commit in one Postgres transaction; reconciliation finds 265,397 unique clean source offsets and 6 indexed dead-letter offsets among 265,403 raw offsets, with none missing](docs/figures/exactly-once-ledger.png)

What the reconciliation checks. The validator commits its offsets and counts in one Postgres transaction, after 1 s or
10,000 records, checked between batches ([perf-validator.md](docs/evidence/perf-validator.md)). After a crash before a
commit, it can republish records after the last committed offset. The lander can write repeats; the hourly and daily
jobs count each `event_id` once per hour or day. `wikistream reconcile` compares raw source offsets with the clean
stream and the dead-letter index. It reports missing or conflicting outcomes and gaps in the commit table.

The producer saves the SSE id of its last published event once a second. When the stream ends, breaks or answers with
an HTTP error, the producer reconnects from that id. It waits 1 s before the first retry and doubles the wait up to
60 s. A reconnect can send an event again; the readers count each `event_id` once.

![Hour finality: hour H is final when the watermark minus 10 minutes is at or past H plus 1 hour; at watermark 05:21:28 the 04:00 hour is final with 112,269 events and the 05:00 hour is still open](docs/figures/hour-finality.png)

Hours close by event time, not by the clock. The watermark is the latest landed event time, each file's latest event
time capped at its latest producer timestamp. An hour is final when the watermark is at least 10 minutes past its end.
Final is a readiness flag: late records can still revise a final hour. The live run closed 03:00 with 113,249 events and
04:00 with 112,269. The partial 02:00 hour holds 291 events: the producer started at 02:59 UTC.

The hourly job rebuilds each changed hour from its Parquet files with pyarrow. A Postgres session lock lets one hourly
runner write at a time; a second runner waits. The hourly container has a 768 MiB memory limit. The measured peak is
293 MiB for the live 14:00 hour (154,751 rows) and 408 MiB for a 1.55 M-row input; the design peak is 1.8 M rows in one
hour. A rebuild of 12 final hours with this code gave the same 2,612 mart rows
([hourly-rebuild-equivalence.txt](docs/evidence/live/hourly-rebuild-equivalence.txt)).

![Expand and contract: the translator turns v1 records into the v2 subject and stream, 276,000 records with 0 dead letters; consumers move to v2 by list; the v1 sunset date is 2027-03-14](docs/figures/expand-contract.png)

A breaking change ships as a new major version. In expand and contract, v1 and v2 run side by side while readers move,
and a translator feeds v2. From the sunset date, the retirement command lets external v1 support end once every
remaining external consumer is marked as migrated; a pull request records it. For consumers that still read v1,
`wikistream sunset-check` sends warn alerts in the 7 days before the sunset date and page alerts from that date. The
alerts go through obskit to `ops.alert` and to the webhook. The live run verified the v2 feed, not a reader cutover or
a retirement.

![Record journey: the same edit as in the animation, from SSE JSON through Avro wire bytes with schema id 882, rules R001 to R010, a Parquet row and a mart row](docs/figures/record-journey.png)

One record through every stage, with the encoded bytes for one fixture edit. The producer time header and the source
offset are assumed values. The animation above uses the same file,
[record-journey.json](docs/figures/record-journey.json). Figure style rules: [STYLE.md](docs/figures/STYLE.md).

## Contracts and the gate

A contract is an [ODCS](https://bitol-io.github.io/open-data-contract-standard/) v3 YAML file next to an Avro schema
(`contracts/wiki.recentchange/v1`). It holds the fields, the quality rules R001 to R010, the promises (such as maximum
lateness) and the list of consumers with their owners. Each registry subject has its own compatibility mode. The mode
here is `FULL_TRANSITIVE`: a new version must be readable by every earlier version and must read all earlier data
([ADR 0001](docs/adr/0001-compatibility-mode-per-subject.md)).

`python -m contractgate check --repo . --base <ref> --head <ref> --out <dir>` runs these steps
([design.md, section 6](docs/design.md#6-ci-gate-python--m-contractgate-check)):

1. **Lint** every contract: YAML shape, rule ids, fields that agree with the schema file, consumer fields that exist.
2. **History**: versions by subject from the base branch's first-parent history; consecutive identical schemas merge.
3. **REG** (Avro): a registry checks the change against the prior schemas the mode selects; CI supplies a temporary one.
4. **RES** (Avro): write sample records with one schema, read them with the other, both ways; the mode filters findings.
5. **BUF** (Protobuf contracts): run `buf breaking` with a customized `FILE` configuration. A deleted field passes only
   if both its number and its name are reserved.
6. **Semantic rules S01 to S07**: a changed accepted domain, changed keys, a changed unit or logical type, a changed
   default, a loosened promise, a removed field that a consumer reads, a downgraded compatibility mode.
7. **Report**: `gate-report.json` and `gate-comment.md`, with the findings and any affected consumers and owners. For a
   breaking change, the Markdown report recommends a new major version.

| Exit code | Meaning |
|---|---|
| 0 | pass |
| 1 | breaking change |
| 2 | lint failure or invalid contract |
| 3 | infrastructure error (for example a shallow clone or an unreachable registry); the gate fails closed |

## Libraries

Two small libraries live in this repository and import nothing from the pipeline code
([design.md, section 10](docs/design.md#10-module-layout)). Another project can use them as a dependency
(`pip install` from a clone, or a `uv` path dependency) and import `obskit` or `dqkit`. Neither library creates its
tables. Here [sql/migrations/0002_ops.sql](sql/migrations/0002_ops.sql) creates `ops.alert`, `ops.metric` and
`ops.dq_result`; another project must create the same tables.

- **`obskit`** holds pure checks that return a `Result` (`freshness`, `null_rate`, `violation_rate`, `dlq_age`,
  `dlq_depth`, `gap_count`, `missing_values`), the `gaps` helper, three database writers (`record`, `alert`, `resolve`),
  `notify` and the `Alert` type. `alert` stores one open row per dedup key in `ops.alert` and can POST it to a webhook
  on insert. Resolving an alert frees its key. Signatures: [interfaces.md](docs/interfaces.md).
- **`dqkit`** runs data-quality checks from a folder. `<id>.error.sql` and `<id>.warn.sql` return the violating rows;
  zero rows is a pass. `<id>.error.py` defines `check(conn)`. `python -m dqkit run` exits 0 when no error-severity check
  has violations, even with warnings, and 1 when one has. It exits 2 for a check crash, a bad invocation, a discovery
  error or a database failure. It writes to `dq_result` on the session search path.

Two settings point `dqkit` at another project: `DQ_CHECKS_DIR` (the folder of check files; here `dq/checks`) and
`DQ_SEARCH_PATH` (a comma list of schemas for the session; here `ops,mart`, so results go to `ops.dq_result`).
`DQ_SEARCH_PATH` is required: without it the insert into `dq_result` fails and the run exits 2. `PG_DSN` names the
database.

## Claude explain

`python -m contractgate explain --report gate-report.json --out explain.md` can write a short advisory note for the pull
request author with the Claude API. It never changes the gate's exit code. Without `ANTHROPIC_API_KEY`, it prints that
it skipped, writes no note and exits 0. With a key, it can reuse a cached note. If the optional `anthropic` package is
missing or the API call fails, it writes a template note. The CI step is `continue-on-error`.

The note is scored by code graders on 6 labeled cases, repeated 3 times, in
[the second run](tests/evals/explain/results/live-2026-12-14-fix1.json) (prompt version 2): all 3 runs passed all 6
cases, and each of the 7 graders passed 18 of 18. Across the 18 notes, the mean API cost was about 0.0082 USD per
note and the median generation time 4.14 s. Six cases is a small set. In them, each note's affected-consumer list
matched the gate report, and no note held a string that the case forbade. That does not show that every note is right.

## Results

| Target | Measured | Evidence |
|---|---|---|
| Raw offsets accounted for in the checked range | 265,403 = 265,397 + 6, 0 missing | [reconcile.txt](docs/evidence/live/reconcile.txt) |
| Hourly mart rows match a recompute for three captured hours | 399 of 399 rows match an independent recompute; 126,488 edits and 225,809 events across the 3 final hours (02:00 partial) | [recompute.md](docs/evidence/live/recompute.md); inputs from [export_recompute.py](scripts/export_recompute.py) |
| Hours become final by event time | 02:00 partial (291 events), 03:00 113,249, 04:00 112,269 | [run-snapshots.txt](docs/evidence/live/run-snapshots.txt) |
| The gate catches breaking changes | 60 of 60 development and 12 of 12 held-back cases scored correctly; 0 false passes, 0 false blocks | [catalog README](docs/evidence/catalog/README.md) |
| Latency from producer batch encoding to validator commit | p50 (median) 515 ms, p99 (99th percentile) 1,009 ms, live | [perf.txt](docs/evidence/live/perf.txt), measured with [latency.py](scripts/latency.py) |
| Validator throughput | 4,943 / 6,439 / 8,185 records/s on three synthetic runs alongside the live pipeline; median about 8,000 across six synthetic runs with the live pipeline stopped | [perf.txt](docs/evidence/live/perf.txt), [perf-validator.md](docs/evidence/perf-validator.md) |
| The daily job refuses an open day | exit 2; 0 rows compared; a closed live day was not run | [daily.txt](docs/evidence/live/daily.txt) |
| Registry outage | 107 records committed during a 3.2 s stop | [drill-registry-outage.txt](docs/evidence/live/drill-registry-outage.txt) |

The probes that fixed the tool facts before design are in [tool-probes.md](docs/evidence/tool-probes.md).

## Known limits

- **Validator throughput is below the specification.** The target is 50,000 records/s ([design.md, section
  1](docs/design.md#1-requirements-and-sizing)). The median is about 8,000 (set medians 8,666 and 7,594; runs 4,396 to
  9,689). In one profiled run, the validator used about one core and spent 61% of wall time publishing, including broker
  confirmations, mostly in `pika` encoding and sending. The stated path is a RabbitMQ stream-protocol client or several
  validator processes. Neither was built ([perf-validator.md](docs/evidence/perf-validator.md)).
- **The daily mart was not run on a closed live day.** The run day was still open, so the daily job refused it, as
  designed. It is tested on fixtures, where its distinct-editor count equals an exact Python set count
  ([test_daily_spark.py](tests/spark/test_daily_spark.py), [SUMMARY.md](docs/evidence/live/SUMMARY.md)).
- **v1 retirement was not reached.** The sunset date is 2027-03-14
  ([drill-expand-contract.txt](docs/evidence/live/drill-expand-contract.txt)).
- **`make register` syncs the live subjects from git history.** It checks for a clean `main`, not for a passing CI run.
  CI uses a temporary registry. Local demos and drills create temporary subjects in the registry they use
  ([design.md, section 6](docs/design.md#6-ci-gate-python--m-contractgate-check)).
- **Gate limits.**
  - A subject that was retired before the base commit and revived in a new directory skips the identity lint.
  - Malformed base metadata can cause an uncaught error. For example, a truthy non-string `consumersFile` can reach a
    path operation when a consumer list changes.
  - History reports an info finding when it skips an unparseable contract, invalid custom-property entries, or a
    missing or non-string `schemaFile` setting. A missing referenced schema file is skipped silently.
  - Lint does not compare ODCS and Avro logical types. Rule S03 compares logical types against earlier versions for
    fields present in both versions.
  - Protobuf checks run a pinned Buf through `npx`. Make the package available locally, or let `npx` download it.
  - Lint does not catch a duplicate Avro field name. The registry rejects the schema with HTTP 422, and the gate
    reports exit 3 (infrastructure) instead of exit 2 (lint).
- **The held-back catalog is 12 cases, of which 11 are unseen.** One case repeats a change the gate was tested on. The
  60 development cases show coverage, not generalization. The scores cover these named cases only
  ([catalog README](docs/evidence/catalog/README.md)).
- **Everything ran on one host.** One broker, one Postgres, one registry. The timings come from one AMD EPYC host with
  8 logical cores and 16 GB of RAM.

## Run it

Prerequisites: Docker with Compose v2, GNU make, [uv](https://docs.astral.sh/uv/), git and Node (for `npx`, used for
`buf`). Python 3.12 or newer.

```bash
uv sync --locked                  # the Python environment from uv.lock
cp .env.example .env              # dev-only passwords; set WIKI_UA to a contact for Wikimedia
make up                           # Postgres, RabbitMQ, Apicurio; builds the app image; creates the streams
make migrate                      # schemas and tables
make register                     # register v1 (run from a clean main)
make register CONTRACT=contracts/wiki.recentchange/v2   # needed only for the v2 translator
make run                          # producer, validator, lander, hourly
make demo                         # the demo in this README
make drill NAME=field-removed     # one failure drill; other names in scripts/drill.py
make perf N=100000                # fixture backlog benchmark; stop the app services first for a stopped-pipeline run
make clean-dev-subjects           # preview subjects absent from local contracts; CONFIRM=1 deletes them all
make down
```

Run the demo after the hourly mart shows a final hour and the validator has committed 20,000 or more raw offsets; the
wait depends on event times and feed activity. `make run` does not start the translator: start `wikistream translate` as
in [interfaces.md](docs/interfaces.md), with the app environment from [compose.yaml](compose.yaml).

Run `make demo` from the checkout that started the stack. The app services bind-mount `./data/landing` from that
checkout. In another clone the folder is empty, so the `landing_files_exist` check fails.

## Tests and CI

| Command | Runs | Result |
|---|---|---|
| `uv run pytest tests/unit -q` | Gate, validator, landing, obskit, dqkit and the rest; needs Postgres and Apicurio (`docker compose up -d --wait postgres registry`) | 335 passed in 22.23 s, run 2026-12-14 at `d115423` ([unit-tests.txt](docs/demo/unit-tests.txt)) |
| `uv run pytest tests/integration/test_<name>.py -q`, once per file, without `test_stack_volumes.py` | Real Postgres, RabbitMQ, Apicurio and the Spark daily job | 102 passed, 1 skipped across 12 files, plus 2 Spark tests, run 2026-12-14 at `3d00e5d` ([integration-tests.txt](docs/demo/integration-tests.txt)); `test_stack_volumes.py` restarts the stack and runs in CI only |
| `uv run python -m contractgate catalog tests/catalog/cases --out <dir>` | The gate on 60 labeled cases | [catalog README](docs/evidence/catalog/README.md) |

[ci.yml](.github/workflows/ci.yml) has four jobs. `check` starts Postgres and Apicurio and runs ruff and the unit tests.
`integration` starts Postgres, RabbitMQ and Apicurio with Compose and runs `pytest tests/integration -m integration`
without `test_daily.py` (Spark); the perf test skips because `RUN_PERF` is unset. `gate` checks the contract against a
temporary registry, writes the report to the job summary, comments on same-repository pull requests and runs the
optional explain step. `gate` does not wait for `check`, so a contract PR gets its verdict even when unit tests fail.
`ci-gate` fails unless the other three jobs succeeded, and it is the required status check on `main`. Actions are
pinned to commit SHAs. Latest runs: [main](https://github.com/DhanushAnegondi/data-contract-gate/actions/runs/49334816513),
[PR #1 blocked](https://github.com/DhanushAnegondi/data-contract-gate/actions/runs/49334856443), [PR #1 fixed](https://github.com/DhanushAnegondi/data-contract-gate/actions/runs/49335310845).

## Repository layout

| Path | What it holds |
|---|---|
| `src/contractgate/` | The gate: lint, history, resolve, semantic rules, buf, register, catalog, explain |
| `src/wikistream/` | Producer, validator, lander, hourly and daily jobs, translator, monitor |
| `src/obskit/`, `src/dqkit/` | The two libraries |
| `contracts/wiki.recentchange/` | Contract v1 and v2: ODCS YAML, Avro schema, consumers |
| `dq/checks/` | The 7 check files |
| `sql/migrations/`, `docker/`, `compose.yaml` | Schema, images, the stack |
| `spark/` | The daily job |
| `scripts/` | `demo.sh`, `drill.py`, `perf_validator.py`, `export_recompute.py`, `recompute_hourly.py`, `latency.py`, `clean_dev_subjects.py` |
| `tests/` | `unit/`, `integration/`, `catalog/` (labeled cases), `lint_fixtures/`, `evals/explain/` |
| `docs/design.md`, `docs/interfaces.md`, `docs/adr/` | Design, interfaces, 4 decision records |
| `docs/evidence/` | Captured runs: `live/`, `catalog/`, probes, perf |
| `docs/figures/`, `docs/demo/` | Figures with HTML sources; transcript, GIFs, whiteboard and renderers |
| `docs/sources/` | Source cards for tool facts |

## Sources

The [source cards](docs/sources) record documentation versions and quotations where available, and flag claims that
could not be verified. Official documentation used: [EventStreams][es] ([card](docs/sources/wikimedia.md)),
[Confluent schema-ID wire format][wire] ([card](docs/sources/avro.md)),
[buf breaking](https://buf.build/docs/reference/cli/buf/breaking/) ([card](docs/sources/buf.md)),
[RabbitMQ streams](https://www.rabbitmq.com/docs/streams#declaring) ([card](docs/sources/rabbitmq.md)),
[PostgreSQL 17 INSERT](https://www.postgresql.org/docs/17/sql-insert.html) ([card](docs/sources/postgres.md)),
[Claude API models][models] ([card](docs/sources/claude-api.md)),
and the cards for [Apicurio](docs/sources/apicurio.md), [ODCS](docs/sources/odcs.md) and [Spark](docs/sources/spark.md).

[es]: https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service
[wire]: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
[models]: https://platform.claude.com/docs/en/about-claude/models/overview

## Credits

- Data: Wikimedia EventStreams `recentchange`, a public stream of the Wikimedia Foundation
  (`https://stream.wikimedia.org/v2/stream/recentchange`). Broker payloads include page titles. The landing Parquet
  keeps metadata (wiki, event type, sizes, timestamps) and the marts keep per-wiki counts, with no titles or article
  text. Credit: the Wikimedia Foundation and Wikimedia project contributors. The data licence was not verified
  ([wm-7](docs/sources/wikimedia.md#wm-7-unsupported-licence-of-the-event-data)); check it before you redistribute the
  captures.
- Logos and icons in the stack figure: svgl, devicon, the gilbarbara logos collection, Lucide and project repositories.
- Fonts in the figures and GIFs: Geist and JetBrains Mono, SIL Open Font License 1.1
  ([Geist](docs/demo/src/fonts/OFL-Geist.txt), [JetBrains Mono](docs/demo/src/fonts/OFL-JetBrainsMono.txt)).

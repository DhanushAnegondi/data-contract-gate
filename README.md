# data-contract-gate

A data contract says what a dataset looks like and what its owner promises. This project enforces one contract at two
points. In CI, a gate blocks a pull request that would break a reader of the contract. At run time, a validator checks
every record of the live Wikimedia `recentchange` stream against the same contract and sends bad records to a
dead-letter stream. Clean records land as Parquet files and become hourly and daily marts in Postgres. The stack is
RabbitMQ 4 streams, Apicurio Registry 3, Postgres 17 and Spark 4, all in Docker on one host.

![Animated data flow in 6 steps: one edit on commonswiki arrives as 588 bytes of SSE JSON; the producer builds an Avro record of 156 bytes; five header bytes 00 00 00 03 72 name schema id 882 and the wire message is 161 bytes; the validator passes rules R001 to R010; the lander writes one Parquet row with a salted editor_key; the hourly job adds one event and bytes_delta -4 to mart.wiki_hourly](docs/demo/dataflow.gif)

One edit from the stream to a mart row. Every value is from [record-journey.json](docs/figures/record-journey.json) (a
fixture edit). Source: [dataflow.html](docs/demo/dataflow.html); a click-through version is
[whiteboard.html](docs/demo/whiteboard.html) (open it from a clone; GitHub does not render it).

## At a glance

Measured in one live run on 2026-12-14 (2 h 15 min, one host with 8 cores and 16 GB). Each row names the file that
holds the command and its verbatim output. Full table: [SUMMARY.md](docs/evidence/live/SUMMARY.md).

| Claim | Number | Evidence |
|---|---|---|
| Every raw record ends in clean or in the dead-letter stream, exactly once | 265,403 read = 265,397 clean + 6 dead letters; 0 missing; exit 0 | [reconcile.txt](docs/evidence/live/reconcile.txt) |
| A removed field blocks the pull request and names its readers | exit 1; findings REG, RES, S06; 6 consumers named | [drill-field-removed.txt](docs/evidence/live/drill-field-removed.txt) |
| A reused Protobuf field number blocks; reserving it passes | exit 1, then exit 0 | [drill-proto-number-reuse.txt](docs/evidence/live/drill-proto-number-reuse.txt) |
| The gate scores labeled schema changes | development set 60 cases: 30 of 30 breaking caught, 30 of 30 safe passed; held-back set 12 cases: 6 of 6 and 6 of 6; 0 false passes, 0 false blocks | [catalog README](docs/evidence/catalog/README.md) |
| The gate is fast | 0.447 / 0.484 / 0.504 s (min / median / max of 5) | [gate-timing.txt](docs/evidence/live/gate-timing.txt) |
| An independent recompute matches the hourly mart | 399 of 399 (wiki, hour) rows equal on all 6 measures; 0 mismatches | [recompute.md](docs/evidence/live/recompute.md) |
| A schema registry outage does not stop data | 107 live records committed during a 3.2 s stop; a new registration fails closed with exit 3 | [drill-registry-outage.txt](docs/evidence/live/drill-registry-outage.txt) |
| A semantic break is caught by the validator | 1,224 dead letters (R006), stream halted, page to the contract owner | [drill-semantic-break.txt](docs/evidence/live/drill-semantic-break.txt) |
| Dead letters can be replayed once | 10,000 published once; a second run publishes 0 | [drill-replay-10k.txt](docs/evidence/live/drill-replay-10k.txt) |
| Expand and contract works | 276,000 records on `rc.v2.clean`, 0 translator dead letters | [drill-expand-contract.txt](docs/evidence/live/drill-expand-contract.txt) |
| No raw editor name is stored | 0 hits in 85,377 Postgres text values and 142 Parquet files | [pii-check.txt](docs/evidence/live/pii-check.txt) |
| Quality checks | 7 of 7 pass, in the app image and on the host | [dq.txt](docs/evidence/live/dq.txt) |
| Validator throughput with 1% bad records | median about 8,000 records/s (6 runs, 4,396 to 9,689) | [perf-validator.md](docs/evidence/perf-validator.md) |

## Demo

![Terminal replay of scripts/demo.sh: a breaking change blocked with gate exit 1 and six consumers named, a fixed change passing with exit 0; validator counts; reconcile over the newest 20,000 offsets with 0 missing; the top 5 wikis of the 04:00 UTC hour; dqkit with 7 passing checks and exit 0; obskit with 0 open alerts; DEMO OK](docs/demo/demo.gif)

The GIF replays the saved run [transcript.md](docs/demo/transcript.md) (2026-12-14, revision `bfee720`). Its timing is
re-timed so each step can be read; the real run took 6 s. Nothing was re-run to make the GIF. Renderer:
[render_terminal.py](docs/demo/src/render_terminal.py).

[scripts/demo.sh](scripts/demo.sh) (`make demo`) runs on the live stack and changes nothing in it. It exits non-zero if
any step fails. The gate steps build a throwaway git repository, so the repository under your hands stays clean.

| Step | What the run shows |
|---|---|
| 1. Gate | A change that drops field `bot` exits 1 with findings REG, RES and S06 and names 6 consumers. A change that adds an optional field exits 0 |
| 2. Counts | The validator's commit table: records read, clean, dead-lettered |
| 3. Reconcile | The newest 20,000 `rc.raw` offsets: 20,000 read, 20,000 clean, 0 dead letters, nothing missing, exit 0 |
| 4. Mart | The top 5 wikis of the newest final hour, 04:00 UTC: commonswiki 42,645 events, wikidatawiki 23,953, enwiki 14,171, zhwiktionary 4,606, mgwiktionary 4,127 |
| 5. dqkit | 7 checks, 0 violations each, exit 0 |
| 6. obskit | 0 open alerts; 3 alerts were raised and closed in the run |

## How it works

![As-built stack: Wikimedia EventStreams SSE feeds the producer, which writes Avro with a schema id to the rc.raw stream; the validator reads rc.raw and writes rc.clean and rc.dlq; a translator writes rc.v2.clean; the lander writes Parquet files and a manifest; the hourly job writes marts in Postgres 17, and a Spark daily job writes daily Parquet that load-daily upserts into the marts; obskit and dqkit write ops.alert and ops.dq_result; GitHub Actions runs the contract gate against a throwaway Apicurio registry; Claude explain is an optional advisory note](docs/figures/stack.png)

The stack as built, from [compose.yaml](compose.yaml) and [ci.yml](.github/workflows/ci.yml). The path in the middle is
the data. The bottom is CI. Source: [stack.html](docs/figures/stack.html).

![Contract gate for one pull request: lint, history, compatibility and semantic rules, then an exit code; the example drops field bot and exits 1 naming 6 consumers](docs/figures/gate-flow.png)

The gate. It lints every contract, rebuilds the earlier versions from git, asks the registry whether the new version
is compatible with all of them, and applies seven rules that no schema check can see. It ends with one exit code. The
example is the field-removed drill ([drill-field-removed.txt](docs/evidence/live/drill-field-removed.txt)).

![Validator split: a live run read 265,403 records, 265,397 went to rc.clean and 6 to rc.dlq (rule R008); a drill with timestamps in milliseconds sent 1,224 to rc.dlq with rule R006, halted and paged](docs/figures/validator-split.png)

The validator splits the stream. A record that breaks a rule goes to `rc.dlq` with the id of the first failing rule.
If too many records fail, the validator stops and pages the owner. In the live run 6 of 265,403 records failed, all by
rule R008 (event time more than 86,400 s before the producer time).

![Exactly-once commits: the validator reads rc.raw offsets, publishes dead-letter and clean records with one confirm per batch, commits in ops.stream_commit in one Postgres transaction, and reconcile proves read equals clean plus dead letters, 265,403 = 265,397 + 6](docs/figures/exactly-once-ledger.png)

How "exactly once" is shown. The validator commits its offsets and its counts in one Postgres transaction. A crash can
repeat at most one commit window of 1 s, so readers drop repeats by `event_id`. `wikistream reconcile` then compares
what was read with what was written and prints any gap.

![Hour finality: hour H is final when the watermark minus 10 minutes is at or past H plus 1 hour; at watermark 05:21:28 the 04:00 hour is final with 112,269 events and the 05:00 hour is still open](docs/figures/hour-finality.png)

Hours close by event time, not by the clock. An hour is final when the watermark, minus 10 minutes, passes its end.
The live run closed 03:00 with 113,249 events and 04:00 with 112,269. The 02:00 hour holds 291 events because the run
started at 02:59 UTC.

![Expand and contract: the translator turns v1 records into the v2 subject and stream, 276,000 records with 0 dead letters; consumers move to v2 by list until the v1 sunset on 2027-03-14](docs/figures/expand-contract.png)

A breaking change ships as a new major version. v1 and v2 run side by side and a translator feeds v2. Each consumer is
marked as migrated, and v1 can be retired only after its sunset date and after every consumer has moved.

![Record journey: the same edit as in the animation, from SSE JSON through Avro wire bytes with schema id 882, rules R001 to R010, a Parquet row and a mart row](docs/figures/record-journey.png)

One record through every stage, with the real bytes. The animation at the top of this page is built from the same
file, [record-journey.json](docs/figures/record-journey.json). The style rules for all figures are in
[STYLE.md](docs/figures/STYLE.md).

## Contracts and the gate

A contract is an [ODCS](https://bitol-io.github.io/open-data-contract-standard/) v3 YAML file next to an Avro schema
(`contracts/wiki.recentchange/v1`). It holds the fields, the quality rules R001 to R010, the promises (such as maximum
lateness) and the list of consumers with their owners. Each registry subject has its own compatibility mode. The mode
here is `FULL_TRANSITIVE`: a new version must be readable by every earlier version and must read all earlier data
([ADR 0001](docs/adr/0001-compatibility-mode-per-subject.md)).

`python -m contractgate check --repo . --base <ref> --head <ref> --out <dir>` runs these steps
([design.md, section 6](docs/design.md)):

1. **Lint** every contract: YAML shape, rule ids, fields that agree with the schema file, consumer fields that exist.
2. **History**: read every earlier version of the subject from git, not from the live registry.
3. **REG**: ask a throwaway registry whether the new version is compatible with all earlier versions.
4. **RES**: resolve sample records written with one schema and read with the other, in both directions.
5. **BUF** (Protobuf contracts): run `buf breaking` with the `FILE` rules; a deleted field passes only if its number and
   name are reserved.
6. **Semantic rules S01 to S07**: a changed accepted domain, changed keys, a changed unit or logical type, a changed
   default, a loosened promise, a removed field that a consumer reads, a downgraded compatibility mode.
7. **Report**: `gate-report.json` and `gate-comment.md`, with the affected consumers, their owners and the way out.

| Exit code | Meaning |
|---|---|
| 0 | pass |
| 1 | breaking change |
| 2 | lint failure or invalid contract |
| 3 | infrastructure error (for example a shallow clone or an unreachable registry); the gate fails closed |

## Libraries

Two small libraries live in this repository and import nothing from the pipeline code
([design.md, section 10](docs/design.md)). Another project can use them by adding this repository as a dependency
(`pip install` from a clone, or a `uv` path dependency) and importing `obskit` or `dqkit`.

- **`obskit`** holds pure checks that return a `Result` (`freshness`, `null_rate`, `violation_rate`, `dlq_age`,
  `dlq_depth`, `gap_count`, `missing_values`) and three writers (`record`, `alert`, `resolve`). An alert is stored in
  `ops.alert` once per dedup key and may be posted to a webhook at most once. Signatures:
  [interfaces.md](docs/interfaces.md).
- **`dqkit`** runs data-quality checks from a folder. `<id>.error.sql` and `<id>.warn.sql` return the violating rows;
  zero rows is a pass. `<id>.error.py` defines `check(conn)`. `python -m dqkit run` exits 0 when no error-severity check
  has violations, 1 when one has, and 2 when a check crashes. It writes `ops.dq_result`.

Two settings point `dqkit` at another project: `DQ_CHECKS_DIR` (the folder of check files; this project uses
`dq/checks`) and `DQ_SEARCH_PATH` (a comma list of schemas for the session, here `ops,mart`). `PG_DSN` names the
database.

## Claude explain

`python -m contractgate explain --report gate-report.json --out explain.md` writes a short advisory note for the pull
request author, using the Claude API. It never changes the gate's exit code. The deterministic gate decides. Without an
`ANTHROPIC_API_KEY` the command prints that it skipped and exits; in CI the step is optional and cannot fail the job.
If the API call fails, a template note is written instead.

The note is scored by code graders on 6 labeled cases, repeated 3 times, in
[fix1](tests/evals/explain/results/live-2026-12-14-fix1.json) (prompt version 2): all 3 runs passed all 6 cases, and
each of the 7 graders passed 18 of 18. The mean cost was about 0.0082 USD per run (0.008206..., rounded) and the median latency 4.14 s. Six cases
is a small set; the result shows that the note names the right consumers and does not invent any, not that every note is
right.

## Results

| Target | Measured | Evidence |
|---|---|---|
| Every raw record is clean or dead-lettered | 265,403 = 265,397 + 6, 0 missing | [reconcile.txt](docs/evidence/live/reconcile.txt) |
| Hourly mart is correct | 399 of 399 rows match an independent recompute; 126,488 edits and 225,809 events across the 3 final hours | [recompute.md](docs/evidence/live/recompute.md) |
| Hours become final by event time | 02:00 partial (291 events), 03:00 113,249, 04:00 112,269 | [run-snapshots.txt](docs/evidence/live/run-snapshots.txt) |
| The gate catches breaking changes | 60 of 60 development and 12 of 12 held-back cases scored correctly; 0 false passes, 0 false blocks | [catalog README](docs/evidence/catalog/README.md) |
| Latency from producer to validator commit | p50 515 ms, p99 1,009 ms (live; includes the producer batch wait) | [perf.txt](docs/evidence/live/perf.txt) |
| Validator throughput | 4,943 / 6,439 / 8,185 records/s in the live run; median about 8,000 on a stopped pipeline | [perf.txt](docs/evidence/live/perf.txt), [perf-validator.md](docs/evidence/perf-validator.md) |
| The daily job refuses an open day | exit 2; 0 rows compared | [daily.txt](docs/evidence/live/daily.txt) |
| Registry outage | 107 records committed during a 3.2 s stop | [drill-registry-outage.txt](docs/evidence/live/drill-registry-outage.txt) |

The probes that fixed the tool facts before design are in [m0-probes.md](docs/evidence/m0-probes.md).

## Known limits

- **Validator throughput is below the specification.** The target is 50,000 records/s. The validator reaches a median of
  about 8,000 records/s (set medians 8,666 and 7,594; runs 4,396 to 9,689). It runs on one core under the Python GIL, and 61% of the time goes to
  the `pika` client encoding and sending messages. The stated path is a client that speaks the RabbitMQ stream protocol,
  or several validator processes. Neither was built ([perf-validator.md](docs/evidence/perf-validator.md)).
- **The daily mart was not run on a closed live day.** The run day was still open, so the daily job refused it, as
  designed. It is tested on fixtures, where its distinct-editor count equals an exact Python set count
  ([SUMMARY.md](docs/evidence/live/SUMMARY.md)).
- **v1 retirement was not reached.** The sunset date is 2027-03-14.
- **The live registry is written only by `make register`** from a clean `main`. CI uses a throwaway registry and
  registers nothing. `register` checks the branch and a clean tree, not that the gate passed for that revision
  ([design.md, section 6](docs/design.md)).
- **Gate limits.**
  - A subject that was retired before the base commit and revived in a new directory skips the identity lint.
  - A base contract whose `consumersFile` or `schemaFile` is not a string crashes the gate.
  - A malformed historical contract is skipped, with an info note in the report.
  - Lint does not compare an ODCS logical type with the Avro logical type; rule S03 catches a change to either one
    against an earlier version.
  - `buf` is fetched with `npx` at run time, so a gate run with Protobuf contracts needs network access.
- **The held-back catalog is 12 cases, of which 11 are unseen.** One case repeats a change the gate was tested on. The
  60 development cases show coverage, not generalization ([catalog README](docs/evidence/catalog/README.md)).
- **Everything ran on one host.** One broker, one Postgres, one registry. The timings are laptop-class timings.

## Run it

Prerequisites: Docker with Compose v2, GNU make, [uv](https://docs.astral.sh/uv/), git and Node (for `npx`, used for
`buf`). Python 3.12 or newer.

```bash
cp .env.example .env              # dev-only passwords; set WIKI_UA to a contact for Wikimedia
make up                           # Postgres, RabbitMQ, Apicurio; builds the app image; creates the streams
make migrate                      # schemas and tables
make register                     # register the contract versions (run from a clean main)
make run                          # producer, validator, lander, hourly
make demo                         # the demo in this README
make drill NAME=field-removed     # one failure drill; other names in scripts/drill.py
make perf N=100000                # validator throughput on a stopped pipeline
make clean-dev-subjects           # dry run; CONFIRM=1 deletes stale registry subjects
make down
```

The hourly mart needs about 70 minutes of running before the first hour is final. The demo's mart step shows the
newest final hour, so run it after that.

## Tests and CI

| Command | Runs | Result |
|---|---|---|
| `uv run pytest tests/unit -q` | Gate, validator, landing, obskit, dqkit and the rest, no Docker | 336 passed in 25.52 s, run 2026-12-14 at `bfee720` ([unit-tests.txt](docs/demo/unit-tests.txt)) |
| `uv run pytest tests/integration -m integration -q` | Real Postgres, RabbitMQ and Apicurio | 96 passed, 1 skipped over 11 files, run 2026-12-14 at `ab6231e` ([integration-tests.txt](docs/demo/integration-tests.txt)); `test_stack_volumes.py` restarts the stack and was not run |
| `uv run python -m contractgate catalog tests/catalog/cases --out <dir>` | The gate on 60 labeled cases | [catalog README](docs/evidence/catalog/README.md) |

[ci.yml](.github/workflows/ci.yml) has four jobs. `check` runs ruff and the unit tests. `integration` starts Postgres,
RabbitMQ and Apicurio with compose and runs the integration tests. `gate` runs `contractgate check` against a throwaway
registry, posts the report as a pull request comment, and runs the optional explain step. `ci-gate` is the one required
check and fails if any other job did not succeed. Actions are pinned to commit SHAs. No CI run is linked here.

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
| `scripts/` | `demo.sh`, `drill.py`, `perf_validator.py`, `recompute_hourly.py`, `clean_dev_subjects.py` |
| `tests/` | `unit/`, `integration/`, `catalog/` (labeled cases), `lint_fixtures/`, `evals/explain/` |
| `docs/design.md`, `docs/interfaces.md`, `docs/adr/` | Design, interfaces, 4 decision records |
| `docs/evidence/` | Captured runs: `live/`, `catalog/`, probes, perf |
| `docs/figures/`, `docs/demo/` | Figures with HTML sources; transcript, GIFs, whiteboard and renderers |
| `docs/sources/` | Source cards for tool facts |

## Sources

Each card in [docs/sources](docs/sources) lists claims with a quote and a version. Official documentation used:
[EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service) ([card](docs/sources/wikimedia.md)),
[Avro wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format) ([card](docs/sources/avro.md)),
[buf breaking](https://buf.build/docs/reference/cli/buf/breaking/) ([card](docs/sources/buf.md)),
[RabbitMQ streams](https://www.rabbitmq.com/docs/streams#declaring) ([card](docs/sources/rabbitmq.md)),
[PostgreSQL 17 INSERT](https://www.postgresql.org/docs/17/sql-insert.html) ([card](docs/sources/postgres.md)),
[Claude API models](https://platform.claude.com/docs/en/about-claude/models/overview) ([card](docs/sources/claude-api.md)),
and the cards for [Apicurio](docs/sources/apicurio.md), [ODCS](docs/sources/odcs.md) and [Spark](docs/sources/spark.md).

## Credits

- Data: Wikimedia EventStreams `recentchange`, a public stream of the Wikimedia Foundation
  (`https://stream.wikimedia.org/v2/stream/recentchange`). The repository keeps event metadata and counts (wiki, page
  title, type, sizes, timestamps) and no page text. The licence of the stream data was not found in the pages read
  ([card wm-7](docs/sources/wikimedia.md)), so it is unverified. The text of Wikimedia wikis is under CC BY-SA, and the
  attribution that licence requires is given here: content and data of the Wikimedia projects belong to their
  contributors and the Wikimedia Foundation. Check the licence before you redistribute the captures.
- Logos in the stack figure: svgl, devicon and the gilbarbara logos collection.
- Fonts in the figures and GIFs: Geist and JetBrains Mono, SIL Open Font License 1.1
  ([Geist](docs/demo/src/fonts/OFL-Geist.txt), [JetBrains Mono](docs/demo/src/fonts/OFL-JetBrainsMono.txt)).

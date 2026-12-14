# Interfaces

The command lines, settings, headers and module seams of the system as built. Design: `docs/design.md`. Citations as
in design.md; "unverified" = no card or probe yet.

## 1. Entry points

Every CLI target, in every package, is `def main(argv: Sequence[str] | None = None) -> int` (named `main` or
`<verb>_main`): it parses `argv` and returns the exit code; an argparse usage error exits 2. Tests and the catalog
scorer call targets in process with an argv list.

`python -m wikistream <cmd>` looks `<cmd>` up in a static table in `src/wikistream/__main__.py`. Each entry is a
`"module:function"` string. The dispatcher imports only that module, calls the target with the remaining arguments and
exits with its return value. A missing or unknown `<cmd>` prints the usage line and exits 2.

| cmd | target |
|---|---|
| streams | `wikistream.streams:main` |
| produce | `wikistream.producer:main` |
| validate | `wikistream.validator:main` |
| replay | `wikistream.replay:main` |
| resume | `wikistream.halt:resume_main` |
| reconcile | `wikistream.reconcile:main` |
| land | `wikistream.lander:main` |
| hourly | `wikistream.hourly:main` |
| daily-inputs | `wikistream.daily_load:inputs_main` |
| load-daily | `wikistream.daily_load:load_main` |
| monitor | `wikistream.monitor:main` |
| translate | `wikistream.translate:main` |
| consumer-seen | `wikistream.sunset:seen_main` |
| sunset-check | `wikistream.sunset:check_main` |
| retire | `wikistream.sunset:retire_main` |

`python -m contractgate <cmd>` uses the same dispatch (table in `src/contractgate/__main__.py`): `lint`, `check`,
`register`, `catalog`, `explain`, each `contractgate.<cmd>:main`. `python -m dqkit run` calls `dqkit.runner:main`.
Spark: `spark-submit spark/daily.py --day D --files <list> --out <dir>`, image `apache/spark:4.3.0` [sp-1].

## 2. CLI arguments and exit codes

| Command | Arguments | Exit codes |
|---|---|---|
| `wikistream streams` | `[--prefix P]` (declares rc.raw, rc.clean, rc.dlq, rc.v2.clean with the retention of design section 3; `make up` runs it) | 0 declared or already equal; 3 a stream exists with other retention |
| `wikistream produce` | none (env) | runs until stopped; 2 config |
| `wikistream validate` | `--contract <dir>` | runs; 2 config; 4 fenced (advisory lock not granted, or the fenced commit inserted 0 rows) |
| `wikistream replay` | `--contract <dir> --rule <id> [--fix ts_ms_to_s] [--limit N] [--dry-run] [--discard --note <text>]`; replays validator dead letters only (rule ids R and D) back to rc.clean; `--discard` marks rows of any rule, P01 and T01 included, without publishing | 0 done (prints published or discarded, still failing); 3 a rule id outside R and D without `--discard`, or infra |
| `wikistream resume` | `--contract <id> --suppress-until <offset\|tail> --note <text>` (`tail` = `tail_offset('rc.raw') - 1`) | 0 closed; 1 no open halt |
| `wikistream reconcile` | `--from A --to B` (rc.raw offsets, B exclusive) | 0 all delivered or in DLQ; 1 mismatch (prints missing, both, ledger gaps) |
| `wikistream land` | none (env `LANDER_STREAM`) | runs; 4 fenced |
| `wikistream hourly` | `[--once] [--rebuild --from-hour H --to-hour H]`; one runner at a time: a second one waits on the session lock | 0; 3 infra |
| `wikistream daily-inputs` | `--day YYYY-MM-DD --out <list file>` | 0; 2 day not closed (event watermark < D + 2 d 01:00) |
| `wikistream load-daily` | `--day D --input <dir> --max-file-id N` | 0; 2 bad input (no Parquet files, no `_SUCCESS` marker in `<dir>`, no rows, wrong columns) or N below the stored `max_file_id` of D |
| `wikistream monitor` | `[--once]` (env `PG_DSN`, `CONTRACTS_DIR`; thresholds from the v1 contract) | runs; 0 after one cycle with `--once`; 2 `PG_DSN` or `CONTRACTS_DIR` missing, the contract file missing, or an SLA property missing; 3 Postgres error |
| `wikistream translate` | `--from-contract <v1 dir> --to-contract <v2 dir>` | runs; 4 fenced |
| `wikistream consumer-seen` | `--id <consumer> --contract <id> --major N` | 0 |
| `wikistream sunset-check` | `--contract <id> [--today YYYY-MM-DD]` | 0 (alerts written through obskit `alert` and posted to `ALERT_WEBHOOK_URL` when new; also a `warn` for each undeclared v1 reader); 2 config |
| `wikistream retire` | `--contract <id> --major N` | 0 retired (an `info` alert through obskit `alert`); 1 refused (before sunset, or a declared non-internal consumer lacks `migrated_to`) |
| `contractgate lint` | `[--base <sha>] [paths]` | 0; 2 |
| `contractgate check` | `--repo <dir> --base <sha> --head <sha> --out <dir> [--subject-prefix P]` | 0 pass; 1 breaking; 2 lint; 3 infra (see below) |
| `contractgate register` | `--contract <dir>` (refuses unless on `main` with a clean tree) | 0 in sync after backfill; 1 409 incompatible [P1]; 3 drift or infra |
| `contractgate catalog` | `<cases dir> --out <dir>` | 0 zero errors, fp and fn, every breaking case fired its check; 1 otherwise; 2 cases dir missing or empty |
| `contractgate explain` | `--report gate-report.json --out explain.md [--cache-dir <dir>]` | 0 always; with no `ANTHROPIC_API_KEY` it prints "skipped" and writes no file |
| `dqkit run` | `[--checks-dir <dir>] [--only <id>]` (`--checks-dir` defaults to `DQ_CHECKS_DIR`) | 0 no error-severity violations; 1 violations; 2 a check crashed, a bad check file name, or a database error; also 2 when `--checks-dir`/`DQ_CHECKS_DIR`, `PG_DSN` or a selected check is missing |

`contractgate check` exit 3: any `GateInfraError`. The report then holds one finding with check `INFRA` and class
`infra`, and no other step runs. Causes: a shallow clone; a failed `git` command or `git archive`; a contract dir
present at `--base` with no history; a registry connection error or HTTP error status; a `buf breaking` run that exits
with a code other than 0 or its "found breaking" code. `exit_code` ranks infra (3) above lint (2) above breaking (1).
`--subject-prefix` (default `gate-`) is put before each `registrySubject`, so the check uses a throwaway subject in the
registry and not the real one. `catalog` passes `catalog-<case id>-`. `check` writes `gate-report.json` and
`gate-comment.md` into `--out`.

`contractgate explain` reads the report and writes the note to `--out`, plus the same result as JSON beside it (`--out`
with suffix `.json`). Cache: one `<sha256>.json` per report in `--cache-dir` (default `.cache/contractgate-explain`);
the key covers the findings, the affected consumers without `contact`, the model and the prompt version. If the
`anthropic` package (extra `llm`) is missing, or the API call fails or returns a bad note, it writes a deterministic
template note instead. A report with no findings, or outcome `pass`, also gets the template. It exits 0 in every case.

`wikistream reconcile` bounds the `rc.clean` read with `Stream.offset_at`. It takes the newest validator commit time
before offset A, subtracts 60 s, and reads `rc.clean` from `offset_at(rc.clean, that time)` to the tail. With no such
commit it reads from offset 0.

Scripts that produced the captured evidence. They read the live stack and write nothing to it:

| Script | Arguments and env | Output |
|---|---|---|
| `scripts/export_recompute.py` | `<out dir> <hour ISO> [<hour ISO> ...]`; env `PG_DSN`, `PG_ADMIN_DSN`, `RABBITMQ_URL`, `REGISTRY_URL`, `LANDING_DIR` | reads rc.raw from offset 0; writes `rc_raw_final_hours.jsonl` (records of those event hours, `user` replaced by a salted hash, `title` dropped) and `mart_wiki_hourly_final_hours.jsonl`; then scans Postgres text columns and landing Parquet for any raw user name it saw and prints the hit counts. `scripts/recompute_hourly.py` reads the two files |
| `scripts/latency.py` | `<since ISO> <until ISO>`; env `PG_DSN`, `RABBITMQ_URL` | prints p50, p95, p99 and max milliseconds from the `produced_at_ms` header to the validator commit that covered each rc.raw record committed in that window |

## 3. Environment variables

| Name | Used by | Value |
|---|---|---|
| `PG_DSN` | all services, dqkit (required), obskit wiring | `postgresql://dcg_app:...@postgres:5432/dcg` |
| `RABBITMQ_URL` | producer, validator, replay, reconcile, lander, translator | `amqp://...@rabbitmq:5672/%2F` |
| `REGISTRY_URL` | producer, validator, replay, translator, contractgate | `http://registry:8080/apis/ccompat/v7` [A2.1] |
| `SCHEMA_CACHE_DIR` | producer, validator, replay, translator, lander | `/var/lib/dcg/schemas` (one `{id}.avsc` per schema id) |
| `CONTRACTS_DIR` | all services; required by the monitor, which reads its thresholds from the v1 contract | `contracts` |
| `LANDING_DIR` | lander, hourly, daily | `/data/landing`; `ops.landing_file.path` is relative to it, each reader joins its own |
| `LANDER_STREAM` | lander | `rc.clean` or `rc.v2.clean` |
| `DCG_EDITOR_SALT` | lander | secret, >= 16 bytes, from `.env` (git-ignored) |
| `WIKI_SSE_URL` | producer | `https://stream.wikimedia.org/v2/stream/recentchange` [wm-1] |
| `WIKI_UA` | producer | `data-contract-gate/<version> (<contact>)` [wm-4] |
| `ALERT_WEBHOOK_URL` | validator (halt page), monitor, sunset-check, retire, through obskit | optional; unset = alerts stay in `ops.alert` only |
| `DQ_CHECKS_DIR` | dqkit | `dq/checks`; default for `--checks-dir`, one of the two is required |
| `DQ_SEARCH_PATH` | dqkit | required here: `ops,mart`. A comma list of schemas (spaces removed) that sets the session `search_path`. dqkit writes to an unqualified `dq_result`, so without it the insert fails and the run exits 2 |
| `ANTHROPIC_API_KEY` | explain | optional [cl-4]; unset = explain skips |

Host services start as `.venv/bin/python -m wikistream ...` or are stopped by the child PID: `uv run` does not
forward SIGTERM to its Python child.

Tunables are constants in code, not env (one value each): producer batch 100 / 100 ms, producer reconnect wait 1 s
doubling to 60 s, validator batch 1,000 / 10 ms, idle tick 10 ms, prefetch 2,000, commit 1 s / 10,000, lander flush
60 s / 50,000, hourly loop 60 s, monitor poll 60 s, halt check 30 s. The lander prefetch equals its flush size
(50,000). Breaker and lateness values come from the contract `slaProperties`. The monitor reads its thresholds from
the v1 contract when it starts (`latency`, `warnViolationRate`, `dlqTriage`, `timeOfAvailability` and the `user`
`nullValues` rule); the DLQ depth limit 1,000 is a constant. Its data comes from Postgres only (`ops.metric`,
`ops.stream_commit`, `ops.dlq_index`, `mart.wiki_hourly`).

## 4. Message headers

All header values are AMQP table values set in `BasicProperties.headers` [pika-3]. Offsets are integers.

| Header | rc.raw | rc.clean | rc.dlq | rc.v2.clean |
|---|---|---|---|---|
| `event_id` | yes | yes | if decoded | yes |
| `produced_at_ms` | yes (producer clock) | copied | copied | copied |
| `contract`, `major` | wiki-recentchange, 1 | copied | copied | wiki-recentchange, 2 |
| `src_stream`, `src_offset` (root) | - | rc.raw, delivery `x-stream-offset` [P2.1] | rc.raw and root offset; absent for P01 | copied |
| `validator` | - | git sha | git sha | copied |
| `replay`, `fix` | - | 0 or 1, fix name | - | 0 or 1, fix name |
| `dlq_key`, `stage`, `input_stream`, `input_offset` | - | - | yes; `dlq_key` = `<stage>:<input_stream>:<input_offset>` | - |
| `rule_id`, `error` (<= 500 chars), `schema_id` (-1 if unreadable), `failed_at_ms` | - | - | yes | - |
| `translated_from` | - | - | T01 only | `rc.clean:<offset>` |

## 5. Signatures and behaviour at module seams

```python
# wikistream.schemas: shared class, real state (memory dict + disk dir)
class RegistryUnavailable(RuntimeError): ...
class UnknownSchemaId(LookupError): ...
class SchemaCache:
    def __init__(self, registry_url: str, cache_dir: Path, subject: str) -> None
    def by_id(self, schema_id: int) -> ParsedSchema
    def id_for(self, schema: dict) -> int

# wikistream.wire; ParsedSchema is the dict fastavro.parse_schema returns [A6.1]
ParsedSchema = dict
class WireError(ValueError): ...
class DecodeError(ValueError): ...
def encode(schema_id: int, schema: ParsedSchema, record: dict) -> bytes
def split(payload: bytes) -> tuple[int, bytes]
def decode(payload: bytes, cache: SchemaCache, reader: ParsedSchema) -> tuple[int, dict]

# wikistream.rmq: the one stream client, shared class
class BrokerUnavailable(RuntimeError): ...
class PublishNotConfirmed(RuntimeError): ...
@dataclass(frozen=True, slots=True)
class Delivery:
    offset: int
    body: bytes
    headers: dict[str, object]
    tag: int
class Stream:
    def __init__(self, url: str) -> None
    def declare(self, stream: str, max_age: str, max_bytes: int) -> None
    def consume(self, stream: str, offset: int, prefetch: int, idle_s: float) -> Iterator[Delivery | None]
    def read_range(self, stream: str, start: int, end: int) -> Iterator[Delivery]
    def tail_offset(self, stream: str) -> int
    def offset_at(self, stream: str, ts_s: float) -> int
    def publish_batch(self, stream: str, messages: Sequence[tuple[bytes, dict[str, object]]]) -> None
    def ack(self, tag: int) -> None
    def close(self) -> None
```

`SchemaCache.by_id`: memory, then `cache_dir/{id}.avsc`, then `GET /schemas/ids/{id}` and `GET
/schemas/ids/{id}/subjects`; the id must be listed under `subject`, else `UnknownSchemaId` (D02); a fetched schema is
written to disk before return. Registry not reachable: `RegistryUnavailable` (transient). `id_for`: lookup only
(`POST /subjects/{subject}` [A2.2]), never registers; not found: `UnknownSchemaId`.

`unit` of a `Rule` sets the unit of the field in `not_after_produced` and `not_before_produced`: `s` (seconds,
default) or `ms`. `value` is in seconds in both cases.

`wire.decode` is the one decode path for validator, lander, translator and replay. Returns (schema id, record).
Errors: `WireError` (D01: magic byte, short payload), `UnknownSchemaId` (D02), `DecodeError` (D03: any fastavro error,
chained), `RegistryUnavailable` (transient, never dead-lettered). A `timestamp-millis` value (v2 `event_ts`) is an
`int` of milliseconds in every Python record, decoded or encoded, never a `datetime`; fastavro's default conversion is
undone inside `decode` (option or conversion unverified, covered by the broker tests).

`Stream` behaviour, pinned by the tests against the broker and copied by `tests/fakes.py` (same errors, ordering):
- `consume`: yields deliveries from `offset` in offset order; yields `None` (an idle tick) after `idle_s` seconds with
  no delivery, so callers flush on time; stops when the caller leaves the loop or calls `close()`, which cancels the
  consumer. Never yields a delivery below `offset`.
- `read_range`: deliveries with `start <= offset < end` in order, then returns; `end` is clamped to `tail_offset()` at
  call time, so it returns at the tail and never waits for new records. A `start` below the first retained offset
  begins at the first retained one (unverified, covered by the broker tests). Acks internally on its own channel.
- `offset_at`: the offset of the first message at or after `ts_s` (epoch seconds, cut to whole seconds); the tail
  offset when no message is that new or the stream gives none within `FIRST_DELIVERY_S` = 2.0 s (measured 4.1 s in
  total on an empty stream, since the tail offset is then read too).
- `tail_offset`: the offset the next published message will get (exclusive end now). Mechanism unverified [rmq-8];
  the broker tests prove it. Waits `FIRST_DELIVERY_S` = 2.0 s for the first delivery (an empty stream costs
  2.0 s), then drains the last chunk until `CHUNK_DRAIN_S` = 2.0 s after that first delivery or 0.2 s of quiet.
- `publish_batch`: publishes every message in order, then waits once for all confirms [rmq-6]; returns only when all
  are confirmed. It waits until every message is acked, nacked or returned, so a reused `Stream` is clean. Any nack,
  return or timeout raises `PublishNotConfirmed`, a lost connection `BrokerUnavailable`; the caller then treats the
  whole batch as unpublished and retries it (readers dedup on `event_id`). pika's BlockingConnection waits per
  message in confirm mode; the mechanism is proven against the p99 < 20 ms SLO by a measured test.
- `ack(tag)`: acks every delivery up to `tag` on the consuming channel (multiple); credit only, stores no position.
- Any call may raise `BrokerUnavailable`: transient; stop, back off, never dead-letter.

```python
# wikistream.rules: pure
@dataclass(frozen=True, slots=True)
class Rule:
    id: str
    field: str
    check: Literal["min_length", "length_between", "regex", "in_set", "between", "not_null",
                   "not_after_produced", "not_before_produced"]
    value: object
    unit: str = "s"
def load_rules(contract: dict) -> list[Rule]  # unit: "ms" if the property has customProperties unit = ms, else "s"
def evaluate(rows: list[dict], produced_at_ms: list[int], rules: Sequence[Rule]) -> list[str | None]

# wikistream.validator: pure core, Breaker, shell in main()
@dataclass(frozen=True, slots=True)
class DeadLetter:
    delivery: Delivery
    rule_id: str
    error: str
    schema_id: int
@dataclass(frozen=True, slots=True)
class BatchResult:
    clean: list[Delivery]
    dead: list[DeadLetter]
def validate_batch(batch: Sequence[Delivery], cache: SchemaCache, reader: ParsedSchema,
                   rules: Sequence[Rule]) -> BatchResult
class Breaker:
    def __init__(self, max_rate: float, window_s: int, min_records: int) -> None
    def add(self, now_s: float, n_in: int, n_dlq: int) -> bool

# System rules (dead-letter rule ids not in the contract): P01 producer, D01-D04 validator, T01 translator.
# D01 wire error, D02 unknown schema id, D03 decode error,
# D04 header `produced_at_ms` missing or not an int (a bool is not an int); the record is dead-lettered
# with the decoded schema id and never reaches the contract rules.

# wikistream.landing: pure
def to_landing_row(record: dict, major: int, src_offset: int, produced_at_ms: int, salt: bytes) -> dict

# wikistream.ledger: the offset ledger of the validator, lander and translator
def lock(dsn: str, consumer: str, stream: str, held: psycopg.Connection | None = None) -> psycopg.Connection | None
def next_offset(conn: psycopg.Connection, consumer: str, stream: str) -> int
def insert_commit(conn: psycopg.Connection, consumer: str, stream: str, first: int, last: int, *,
                  n_in: int, n_out: int, n_dlq: int) -> bool
def heartbeat(conn: psycopg.Connection, consumer: str, contract: str, major: int) -> None

# wikistream.hourly: pure core beside its shell
def hourly_rows(table: pa.Table) -> list[dict]

# obskit: pure checks plus three writers; imports only psycopg and the stdlib
@dataclass(frozen=True, slots=True)
class Result:
    check_id: str
    subject: str
    value: float
    limit: float
    ok: bool
@dataclass(frozen=True, slots=True)
class Alert:
    check_id: str
    subject: str
    severity: Literal["info", "warn", "page"]
    owner: str
    message: str
    dedup_key: str
def freshness(subject: str, newest_ms: int | None, now_ms: int, max_age_s: int) -> Result  # None: age inf, ok False
def null_rate(subject: str, nulls: int, total: int, max_pct: float) -> Result
def violation_rate(subject: str, n_dlq: int, n_in: int, max_pct: float) -> Result
def gaps(ranges: Sequence[tuple[int, int]]) -> list[tuple[int, int]]  # holes between sorted ranges
def gap_count(subject: str, ranges: Sequence[tuple[int, int]]) -> Result  # value = offsets in holes, limit 0
def dlq_age(subject: str, oldest_failed_ms: int | None, now_ms: int, max_age_s: int) -> Result
def dlq_depth(subject: str, depth: int, max_depth: int) -> Result  # value = depth, ok if depth <= max_depth
def missing_values(subject: str, expected: set[str], seen: set[str]) -> Result  # value = len(expected - seen), limit 0
def record(conn, results: Sequence[Result]) -> None
def alert(conn, alert: Alert, webhook_url: str | None = None) -> bool
def resolve(conn, dedup_key: str) -> bool  # closes the open alert with this key; True if one was closed
def notify(url: str, a: Alert) -> None  # POST as JSON, header Idempotency-Key = dedup_key; a failure is logged

# wikistream.monitor (not in obskit): thresholds from the contract, one pass of the monitor
@dataclass(frozen=True, slots=True)
class Limits:
    freshness_s: int
    null_user_pct: float
    violation_warn_pct: float
    dlq_triage_s: int
    final_after_ms: int
def limits(contract: dict) -> Limits  # KeyError when an SLA property is missing
def cycle(conn: psycopg.Connection, now: datetime, limit: Limits,
          webhook_url: str | None = None) -> None  # collect, record, publish, commit

# dqkit
@dataclass(frozen=True, slots=True)
class Check:
    id: str
    severity: Literal["warn", "error"]
    kind: Literal["sql", "py"]
    path: Path
def discover(checks_dir: Path) -> list[Check]
def run(conn, checks: Sequence[Check], run_id: UUID) -> list[tuple[Check, int]]

# contractgate: checks are functions; no check class hierarchy
class GateInfraError(RuntimeError): ...
@dataclass(frozen=True, slots=True)
class PriorVersion:
    version: int
    sha: str
    schema_text: str
    contract: dict
@dataclass(frozen=True, slots=True)
class Finding:  # positional: check, contract, failure_class, message; the rest keyword-only, default None
    check: str
    contract: str
    field: str | None = None
    direction: Literal["backward", "forward", "both"] | None = None
    baseline_version: int | None = None
    failure_class: Literal["breaking", "lint", "infra", "info"]
    old: str | None = None
    new: str | None = None
    message: str
@dataclass(frozen=True, slots=True)
class StepRun:
    step: str
    ran: bool
    duration_ms: int
@dataclass(frozen=True, slots=True)
class GateReport:
    outcome: Literal["pass", "breaking", "lint", "infra"]
    exit: int
    base_sha: str
    head_sha: str
    started_at: str
    duration_ms: int
    steps: list[StepRun]
    findings: list[Finding]
    affected: list[dict]
def schema_format(contract: dict) -> Literal["avro", "protobuf"]
def lint(contract_dir: Path, odcs_schema: dict, base_contract: dict | None) -> list[Finding]
@dataclass(frozen=True)
class DirRevision:
    version: int
    sha: str
    contract_dir: Path
@dataclass(frozen=True)
class History:
    versions: list[PriorVersion]
    dir_revisions: list[DirRevision]
    skipped: dict[Path, str]  # contract.yaml path -> first sha where it was not a valid contract
def subject_history(repo: Path, ref: str, subject: str) -> History
def registry_check(registry_url: str, subject: str, mode: str, prior: list[PriorVersion], new: str) -> list[Finding]
def resolve(prior: list[PriorVersion], new: str) -> list[Finding]
def buf_build(head_root: Path, contract_dir: Path) -> list[Finding]
def buf_breaking(repo: Path, revisions: list[DirRevision], head_dir: Path) -> list[Finding]
def semantic_diff(old: PriorVersion, new: PriorVersion, consumers: dict) -> list[Finding]
def affected(findings: Sequence[Finding], base_consumers: dict, head_consumers: dict) -> list[dict]
def render(report: GateReport) -> str
def exit_code(findings: Sequence[Finding]) -> int
```

`subject_history(repo, ref, subject)` is the one history resolver for `check`, `catalog` and `register`: the
first-parent commits of `ref` that hold any contract declaring `subject`, in any directory and under any schema file
name; consecutive equal schemas collapsed, `version` 1-based. It raises `GateInfraError` on a shallow repository. A
subject that no contract in the history of `ref` declares returns no versions (bootstrap). Direction:
`backward` = new reader on old data, `forward` = old reader on new data.

dqkit check files: `<id>.error.sql` / `<id>.warn.sql` return violating rows (zero rows = pass); `<id>.error.py` /
`<id>.warn.py` define `check(conn) -> list[dict]`. Project checks: `hourly_vs_daily.error.sql`,
`daily_stale.warn.sql`, `commit_overlaps.error.sql`, `dlq_untriaged_age.warn.sql`, `hourly_sanity.error.sql`,
`hour_not_final.warn.sql`, `landing_files_exist.error.py`.

## 6. File formats

Landing Parquet (one schema for v1 and v2 input): `src_offset int64, event_id string, wiki string, type string,
namespace int32, editor_key fixed_size_binary(16) null, bot bool, minor bool null, event_ts_ms int64,
length_old int64 null, length_new int64 null, produced_at_ms int64`.

`gate-report.json` (written by `contractgate check` into `--out`; read by `explain` and the workflow):
```json
{
  "outcome": "pass | breaking | lint | infra",
  "exit": 0,
  "base_sha": "40-hex", "head_sha": "40-hex",
  "started_at": "ISO-8601 UTC", "duration_ms": 0,
  "steps": [{"step": "format | lint | history | REG | RES | BUF | semantic | affected", "ran": true, "duration_ms": 0}],
  "findings": [{"check": "REG | RES | BUF | S01..S07 | L<nn> | INFRA | INFO", "contract": "wiki-recentchange",
                "field": "bot or null", "direction": "backward | forward | both | null", "baseline_version": 1,
                "class": "breaking | lint | infra | info", "old": "text or null", "new": "text or null",
                "message": "text"}],
  "affected": [{"id": "lander", "owner": "wiki-ingest", "contact": "wiki-ingest-oncall", "fields_hit": ["bot"],
                "reason": "field | whole_record | no_field"}]
}
```
`outcome` and `exit` agree (pass 0, breaking 1, lint 2, infra 3). `class` is `Finding.failure_class`; `info` never
changes the exit code and names no consumer (today only `INFO`: an old `contract.yaml` the history scan skipped, or
a removed contract that was not valid at base).

Lint codes only `check` raises (they compare the whole tree or base with head):

| Code | Meaning |
|---|---|
| L14 | Two contract directories at head declare the same registrySubject. |
| L15 | A registrySubject declared at base is declared by no contract at head, and the base contract is not retired (its `sunsetDate` has not passed, or a consumer without `internal: true` lacks `migrated_to`). |

Sidecar:
`explain.md` beside it; the workflow posts `gate-comment.md` and `explain.md` in one PR comment.

Catalog `case.yaml`: `id, format: avro|protobuf, label: breaking|safe, expect_check, why`.
`score.json` (in `contractgate catalog --out`, `docs/evidence/catalog/` for the scored run): `{"tp", "tn", "fp", "fn",
"errors", "cases": [{"id", "label", "expect_check", "predicted", "exit", "checks_ran", "checks_fired"}]}`.
`expect_check` is copied from `case.yaml` (null if absent). `predicted` is `breaking` for exit 1, `safe` for exit 0 and
`error` for any other exit or a crashed case (then `exit` is null and both check lists are empty). `checks_ran` lists
the report steps that ran. `checks_fired` lists the sorted check ids of the findings. Catalog exit 0 needs zero
`fp`, `fn` and `errors`, and every `breaking` case must have its `expect_check` in `checks_fired`; the command
refuses (exit 1) an `--out` inside the cases dir.
`consumers.yaml` entry: `id, owner, contact, reads, fields, purpose, since`, optional `internal: true`, and
`migrated_to: 2` once that consumer has moved (design section 7).

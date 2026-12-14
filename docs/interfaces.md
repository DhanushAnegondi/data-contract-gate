# DE-08 interfaces

Status: proposed (run 2026-12-14-M0.3). Design: `docs/design.md`. A change to a signature here is a change request to
the lead, because two units code against it. Citations as in design.md; "unverified" = no card or probe yet.

## 1. Entry points

`python -m wikistream <cmd>` dispatches through a static table in `src/wikistream/__main__.py` (M1.1), each entry a
`"module:function"` string imported lazily, so a unit owns only its module:

| cmd | target | owner |
|---|---|---|
| produce | `wikistream.producer:main` | M1.3 |
| validate | `wikistream.validator:main` | M1.3 |
| replay | `wikistream.replay:main` | M1.3 |
| resume | `wikistream.halt:resume_main` | M1.3 |
| reconcile | `wikistream.reconcile:main` | M1.3 |
| land | `wikistream.lander:main` | M1.4 |
| hourly | `wikistream.hourly:main` | M1.4 |
| daily-inputs | `wikistream.daily_load:inputs_main` | M1.4 |
| load-daily | `wikistream.daily_load:load_main` | M1.4 |
| monitor | `wikistream.monitor:main` | M1.5 |
| translate | `wikistream.translate:main` | M1.8 |
| consumer-seen | `wikistream.sunset:seen_main` | M1.8 |
| sunset-check | `wikistream.sunset:check_main` | M1.8 |
| retire | `wikistream.sunset:retire_main` | M1.8 |

`python -m contractgate <cmd>` (table in `src/contractgate/__main__.py`, M1.2): `lint`, `check`, `register`, `drift`,
`catalog` (M1.2), `explain` -> `contractgate.explain:main` (M1.7). `python -m dqkit run` (M1.6).
Spark: `spark-submit spark/daily.py --day D --files <list> --out <dir>` (M1.4), image `apache/spark:4.3.0` [sp-1].

## 2. CLI arguments and exit codes

| Command | Arguments | Exit codes |
|---|---|---|
| `wikistream produce` | none (env) | runs until stopped; 2 config |
| `wikistream validate` | `--contract <dir>` | runs; 2 config; 4 fenced (another validator committed) |
| `wikistream replay` | `--contract <dir> --rule <id> [--fix <name>] [--limit N] [--dry-run] [--discard --note <text>]` | 0 done (prints published, still failing); 3 infra |
| `wikistream resume` | `--contract <id> --suppress-until <offset\|tail> --note <text>` | 0 closed; 1 no open halt |
| `wikistream reconcile` | `--from A --to B` (rc.raw offsets, B exclusive) | 0 all delivered or in DLQ; 1 mismatch (prints missing, both, ledger gaps) |
| `wikistream land` | none (env `LANDER_STREAM`) | runs; 4 fenced |
| `wikistream hourly` | `[--once] [--rebuild --from-hour H --to-hour H]` | 0; 3 infra |
| `wikistream daily-inputs` | `--day YYYY-MM-DD --out <list file>` | 0; 2 day not closed (event watermark < D + 2 d 01:00) |
| `wikistream load-daily` | `--day D --input <dir> --max-file-id N` | 0; 2 bad input |
| `wikistream translate` | `--from-contract <v1 dir> --to-contract <v2 dir>` | runs; 4 fenced |
| `wikistream consumer-seen` | `--id <consumer> --contract <id> --major N` | 0 |
| `wikistream sunset-check` | `--contract <id>` | 0 (alerts written) |
| `wikistream retire` | `--contract <id> --major N` | 0 retired; 1 refused (before sunset or consumer still on it) |
| `contractgate lint` | `[paths]` | 0; 2 |
| `contractgate check` | `--base <ref> --head <ref> --out <dir>` | 0 pass; 1 breaking; 2 lint; 3 infra |
| `contractgate register` | `--contract <dir>` (refuses unless on `main` with a clean tree) | 0 registered or already present; 1 409 incompatible [P1]; 3 infra |
| `contractgate drift` | `--contract <dir>` | 0 registry equals git history; 1 drift; 3 infra |
| `contractgate catalog` | `<catalog dir>` | 0 zero errors; 1 any misclassification |
| `contractgate explain` | `--report gate-report.json --out explain.md` | 0 always, also with no API key (writes "skipped") |
| `dqkit run` | `[--checks-dir] [--only <id>]` | 0 no error-severity violations; 1 violations; 2 a check crashed |

## 3. Environment variables

| Name | Used by | Value |
|---|---|---|
| `PG_DSN` | all services, dqkit, obskit wiring | `postgresql://dcg_app:...@postgres:5432/dcg` |
| `RABBITMQ_URL` | producer, validator, replay, reconcile, lander, translator, monitor | `amqp://...@rabbitmq:5672/%2F` |
| `REGISTRY_URL` | producer, validator, translator, contractgate | `http://registry:8080/apis/ccompat/v7` [A2.1] |
| `SCHEMA_CACHE_DIR` | producer, validator, translator, lander | `/var/lib/dcg/schemas` (one `{id}.avsc` per schema id) |
| `CONTRACTS_DIR` | all | `contracts` |
| `LANDING_DIR` | lander, hourly, daily | `/data/landing` |
| `LANDER_STREAM` | lander | `rc.clean` or `rc.v2.clean` |
| `DCG_EDITOR_SALT` | lander | secret, >= 16 bytes, from `.env` (git-ignored) |
| `WIKI_SSE_URL` | producer | `https://stream.wikimedia.org/v2/stream/recentchange` [wm-1] |
| `WIKI_UA` | producer | `data-contract-gate/<version> (<contact>)` [wm-4] |
| `ALERT_WEBHOOK_URL` | obskit | optional |
| `DQ_CHECKS_DIR` | dqkit | `dq/checks` |
| `ANTHROPIC_API_KEY` | explain | optional [cl-4] |

Tunables are constants in code, not env (one value each): batch 1,000 / 10 ms, prefetch 2,000, commit 1 s / 10,000,
lander flush 60 s / 50,000, hourly loop 60 s. Breaker and lateness values come from the contract `slaProperties`.

## 4. Message headers

All header values are AMQP table values set in `BasicProperties.headers` [pika-3]. Offsets are integers.

| Header | rc.raw | rc.clean | rc.dlq | rc.v2.clean |
|---|---|---|---|---|
| `event_id` | yes | yes | if decoded | yes |
| `produced_at_ms` | yes (producer clock) | copied | copied | copied |
| `contract`, `major` | wiki-recentchange, 1 | copied | copied | wiki-recentchange, 2 |
| `src_stream`, `src_offset` | - | rc.raw, delivery `x-stream-offset` [P2.1] | rc.raw (or sse) | copied |
| `validator` | - | git sha | git sha | copied |
| `replay`, `fix` | - | 0 or 1, fix name | - | copied |
| `dlq_key`, `rule_id`, `error`, `schema_id`, `failed_at_ms` | - | - | yes | - |
| `translated_from` | - | - | T01 only | `rc.clean:<offset>` |

## 5. Signatures at module seams (no bodies)

```python
# wikistream.wire (M1.3); ParsedSchema is the dict fastavro.parse_schema returns [A6.1]
ParsedSchema = dict
class WireError(ValueError): ...
def encode(schema_id: int, schema: ParsedSchema, record: dict) -> bytes
def split(payload: bytes) -> tuple[int, bytes]

# wikistream.schemas (M1.3): real state (memory dict + disk dir)
class RegistryUnavailable(RuntimeError): ...
class UnknownSchemaId(LookupError): ...
class SchemaCache:
    def __init__(self, registry_url: str, cache_dir: Path, subject: str) -> None
    def by_id(self, schema_id: int) -> ParsedSchema
    def id_for(self, schema: dict) -> int

# wikistream.rmq (M1.3): the one stream client
@dataclass(frozen=True, slots=True)
class Delivery:
    offset: int
    body: bytes
    headers: dict[str, object]
    tag: int
class Stream:
    def __init__(self, url: str) -> None
    def consume(self, stream: str, offset: int | str, prefetch: int) -> Iterator[Delivery]
    def publish(self, stream: str, messages: Sequence[tuple[bytes, dict[str, object]]]) -> None
    def ack(self, tag: int) -> None
    def declare(self, stream: str, max_age: str, max_bytes: int) -> None

# wikistream.rules (M1.3): pure
@dataclass(frozen=True, slots=True)
class Rule:
    id: str
    field: str
    check: Literal["min_length", "length_between", "regex", "in_set", "between", "not_null",
                   "not_after_produced", "not_before_produced"]
    value: object
def load_rules(contract: dict) -> list[Rule]
def evaluate(rows: list[dict], produced_at_ms: list[int], rules: Sequence[Rule]) -> list[str | None]

# wikistream.validator (M1.3): pure core, shell in main()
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

# wikistream.breaker (M1.3): real state
class Breaker:
    def __init__(self, max_rate: float, window_s: int, min_records: int) -> None
    def add(self, now_s: float, n_in: int, n_dlq: int) -> bool

# wikistream.landing (M1.4): pure
def to_landing_row(record: dict, major: int, src_offset: int, produced_at_ms: int, salt: bytes) -> dict
def hourly_rows(table: pa.Table) -> list[dict]

# obskit (M1.5): pure checks plus two writers; imports only psycopg and the stdlib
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
def freshness(subject: str, newest_ms: int, now_ms: int, max_age_s: int) -> Result
def null_rate(subject: str, nulls: int, total: int, max_pct: float) -> Result
def violation_rate(subject: str, n_dlq: int, n_in: int, max_pct: float) -> Result
def gaps(ranges: Sequence[tuple[int, int]]) -> list[tuple[int, int]]
def dlq_age(subject: str, oldest_failed_ms: int | None, now_ms: int, max_age_s: int) -> Result
def missing_values(subject: str, expected: set[str], seen: set[str]) -> Result
def record(conn, results: Sequence[Result]) -> None
def alert(conn, alert: Alert, webhook_url: str | None = None) -> bool

# dqkit (M1.6)
@dataclass(frozen=True, slots=True)
class Check:
    id: str
    severity: Literal["warn", "error"]
    kind: Literal["sql", "py"]
    path: Path
def discover(checks_dir: Path) -> list[Check]
def run(conn, checks: Sequence[Check], run_id: UUID) -> list[tuple[Check, int]]

# contractgate (M1.2)
@dataclass(frozen=True, slots=True)
class Finding:
    check: str
    contract: str
    field: str | None
    old: str | None
    new: str | None
    breaking: bool
    message: str
def lint(contract_dir: Path, odcs_schema: dict) -> list[Finding]
def prior_schemas(repo: Path, base_ref: str, schema_path: Path) -> list[dict]
def registry_check(registry_url: str, subject: str, prior: list[dict], new: dict) -> list[Finding]
def resolve(prior: list[dict], new: dict) -> list[Finding]
def buf_breaking(proto_dir: Path, against: str) -> list[Finding]
def semantic_diff(old: dict, new: dict, consumers: dict) -> list[Finding]
def affected(findings: Sequence[Finding], consumers: dict) -> list[dict]
def render(findings: Sequence[Finding], affected: list[dict]) -> tuple[dict, str]
def exit_code(findings: Sequence[Finding]) -> int
```

dqkit check files: `<id>.error.sql` / `<id>.warn.sql` return violating rows (zero rows = pass); `<id>.error.py` /
`<id>.warn.py` define `check(conn) -> list[dict]`. Project checks: `hourly_vs_daily.error.sql`,
`daily_stale.warn.sql`, `commit_gaps.error.sql`, `dlq_untriaged_age.warn.sql`.

## 6. File formats

Landing Parquet (one schema for v1 and v2 input): `src_offset int64, event_id string, wiki string, type string,
namespace int32, editor_key fixed_size_binary(16) null, bot bool, minor bool null, event_ts_ms int64,
length_old int64 null, length_new int64 null, produced_at_ms int64`.
`gate-report.json`: `{"verdict": "pass|blocked|error", "exit": 0, "findings": [Finding...], "affected": [{"id",
"owner", "contact", "fields"}], "base": sha, "head": sha, "duration_s": n}`.
Catalog `case.yaml`: `id, format: avro|protobuf, label: breaking|safe, expect_check, why`.
`tests/catalog/score.json`: `{"tp", "tn", "fp", "fn", "cases": [{"id", "label", "predicted", "checks_fired"}]}`.

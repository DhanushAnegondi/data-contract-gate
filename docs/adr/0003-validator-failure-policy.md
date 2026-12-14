# ADR 0003: validator failure policy

Status: proposed (2026-12-14, run 2026-12-14-M0.3; amended in M0.3b after review). One-way door for consumers: it defines what "clean" promises.

## Context
Isolated bad records must not stop good data; a producer that breaks in bulk must not leak half the data quietly
(spec decision "dead letter per record, halt above 5% failures in 5 min").

## Decision
1. Deterministic failures (contract rules R001-R010, decode D01-D03; also producer P01 and translator T01) go to
   rc.dlq one record at a time with the failing stage's input bytes and the headers in design section 4. Every
   writer publishes with confirm, then indexes the row in `ops.dlq_index`, then commits. Good records keep flowing in order.
2. Transient failures (registry unreachable, Postgres down, broker down) never go to the DLQ: the validator stops,
   acks nothing, and retries with backoff 1..60 s. A record parked for a blip would count as handled and never replay.
3. Halt: more than 5% of records in the last 300 s of processing, with at least 500 records in the window. Halt
   finishes the batch, writes `ops.halt` in the same transaction as the batch's offset commit, pages the contract
   owner through obskit, and stops consuming until `wikistream resume`. A restart does not resume: the open halt row blocks it.
4. Resume takes `--suppress-until`; offsets up to it never enter the breaker window (a straddling batch is split),
   so the broken backlog drains to the DLQ without tripping again. Replay with a named fix re-validates and
   re-injects, deduped by `dlq_key` (`<stage>:<input_stream>:<input_offset>`) and `event_id`.
5. Warn at 0.1% over 5 min (obskit, no halt). DLQ age over 24 h alerts.

## Alternatives
Drop bad records: loses data, no replay. Rejected. Halt on the first bad record: one malformed edit stops all wikis.
Rejected. DLQ without breaker: a schema break sends everything to the DLQ and the stream runs on. Rejected.

## Consequences and reverse trigger
The 5% cap is from the spec, not measured. M3.1 measures the normal violation rate on live traffic; if it exceeds
0.5% (one tenth of the cap), the rules or the cap are wrong and come back to the lead. The min-500 floor means a halt
needs at least 25 bad records in 5 minutes.

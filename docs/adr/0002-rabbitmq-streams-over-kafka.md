# ADR 0002: RabbitMQ streams over Kafka

Status: proposed (2026-12-14, run 2026-12-14-M0.3; amended in M0.3b after review). Stack fixed by the lead; this records the consequences.
One-way door: stream layout and the offset model shape every consumer.

## Context
The pipeline needs an append-only log with offsets, replay from any point, retention, and publisher confirms, on one
laptop with the fewest moving parts (PLAN non-goals: no Kafka).

## Decision
RabbitMQ 4 streams over AMQP 0.9.1 with pika: `x-queue-type=stream` [rmq-1], retention by `x-max-age` and
`x-max-length-bytes` [rmq-2], reads from a numeric offset [rmq-4, P2.2], non-destructive reads [rmq-5], confirms after
quorum replication [rmq-6]. Each delivery carries its offset in `x-stream-offset` [P2.1] (the docs do not say so
[rmq-8]; the probe does). Consumers set a prefetch and ack [P2.3, rmq-3].
Offsets are stored in Postgres (`ops.stream_commit`, fenced per consumer and stream), not by the broker. All calls go
through `wikistream.rmq.Stream`: consume with an idle tick, bounded `read_range [start, end)` that returns at the tail,
`tail_offset`, and `publish_batch` with one confirm wait per batch (`docs/interfaces.md` section 5).

## What Kafka would give and this design replaces
- Partitions: one stream is one ordering domain and one validator; throughput is bounded by one Python process.
- Transactions covering offsets and output: none here. Effectively-once comes from sink dedup on `event_id` and
  `src_offset`, and from fenced offset commits in Postgres.
- Schema registry clients and `auto.register.schemas`: not used; the producer only looks ids up [A2.2].

## Alternatives
Kafka (KRaft) + Confluent serializers: more components, rejected by the lead. Plain RabbitMQ queues: destructive reads,
no replay. Rejected.

## Consequences and reverse trigger
pika 1.5.1 BlockingConnection is deprecated [P2.4, pika-4] and waits per message in confirm mode; the publish
mechanism is M1.3's choice inside `wikistream.rmq`, proven against the p99 < 20 ms SLO by a measured test. Reverse trigger:
the measured validator maximum (M3.1) is below 2x the measured peak source rate, or a second ordering domain is needed:
then RabbitMQ super streams or Kafka, decided by a new ADR. At 10x volume the 10 GB byte cap holds about one day per
stream (design section 1): raise disk or lower retention by a new ADR.

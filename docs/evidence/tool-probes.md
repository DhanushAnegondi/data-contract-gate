# Tool probes: facts the docs left open, settled by a real run (2026-12-14)

Versions: Apicurio Registry 3.4.0 (quay.io/apicurio/apicurio-registry:latest-release, Java 21), RabbitMQ 4.2.9
(rabbitmq:4.2-management), pika 1.5.1.

## P1. Apicurio Confluent-compatible API and transitive compatibility
Subject t1 set to FULL_TRANSITIVE. v1 = {a:int}; v2 = {a:int, b:string default "x"};
v3 = {a:int, b:string} (no default).

| Call | Result |
|---|---|
| PUT /config/t1 FULL_TRANSITIVE | {"compatibility":"FULL_TRANSITIVE","normalize":false} |
| POST /subjects/t1/versions v1, v2 | {"id":1}, {"id":2} |
| POST /compatibility/subjects/t1/versions/latest?verbose=true v3 | {"is_compatible":true} 200 |
| POST /compatibility/subjects/t1/versions?verbose=true v3 | {"is_compatible":false,"messages":["b at /fields/1"]} 200 |
| POST /subjects/t1/versions v3 | 409 "Schema being registered is incompatible with an earlier schema ..." |
| Subject t2 with FULL: v1, v2, then v3 | v3 accepted (200) |
| POST /subjects/t1 (lookup v1) | {"subject":"t1","version":1,"id":1,...} |
| GET /config (global) | {"compatibilityLevel":"NONE"} |

Findings:
1. The check against `versions/latest` ignores the transitive level. A gate must test against `versions` (all).
2. Plain FULL accepts v3 although v3 cannot read v1 data: the spec's classic transitive bug, reproduced.
3. The global default is NONE: a subject with no explicit rule accepts any change. The gate sets the rule per subject.

## P2. RabbitMQ stream offsets over AMQP 0.9.1 (pika)
Stream probe.s (x-queue-type=stream, x-max-age=7D), 5 messages published with publisher confirms.

| Read | Delivered (x-stream-offset header, src header, body) |
|---|---|
| x-stream-offset=first | (0,0,m0) (1,1,m1) (2,2,m2) (3,3,m3) (4,4,m4) |
| x-stream-offset=3 | (3,3,m3) (4,4,m4) |
| auto_ack consumer, no basic_qos | 406 PRECONDITION_FAILED - consumer prefetch count is not set for stream queue |

Findings:
1. Every delivered message carries its own offset in the `x-stream-offset` header: the source offset for DLQ
   records and for dedup is free.
2. A consumer restarts exactly at a stored offset (numeric `x-stream-offset`).
3. A stream consumer must set a prefetch (basic_qos) and ack manually.
4. pika 1.5.1 marks BlockingConnection deprecated (removed in 2.0) in favour of the thread-safe `pika.Connection`.

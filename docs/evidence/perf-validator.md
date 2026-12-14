# Validator throughput

Measured 2026-12-14. Result: about 8,000 records per second with 1% bad records. No code was changed: no single safe
change can reach a 1.5x speed-up, because most of the time goes to the RabbitMQ client library's work of encoding and
sending each published message.

## Machine and command

AMD EPYC, 8 logical cores, 16 GB RAM, Python 3.12.3, pika 1.5.1, pyarrow 26.0.1, fastavro 1.14.0.
Postgres, RabbitMQ and the registry ran in Docker. The producer, validator, lander and hourly services were stopped
first (`docker compose --profile app stop producer validator lander hourly`), and restarted afterwards.

```
make perf N=100000 BAD_EVERY=100 RUNS=3
```

`scripts/perf_validator.py` gives each run its own database, streams and registry subject, and removes all three
afterwards. It publishes 100,000 fixture events, with every 100th event's timestamp in milliseconds so that rule R006
dead-letters it. It then times `validator.run` in-process over that backlog until offset 99,999. A run whose counts
differ from 99,000 clean, 1,000 dead-lettered and exit 0 prints `counts=WRONG` and fails the command.
`--profile <file>` writes a cProfile of the first run's validation.

## Runs

Both sets of runs used the same code.

| Set | Run 1 | Run 2 | Run 3 | Median |
|---|---|---|---|---|
| First set | 4,396 rec/s | 8,666 rec/s | 9,689 rec/s | 8,666 rec/s |
| Second set | 6,726 rec/s | 7,594 rec/s | 8,495 rec/s | 7,594 rec/s |

Every run reported 99,000 clean, 1,000 dead-lettered (all R006) and validator exit 0. The median of all six runs is
about 8,000 rec/s.

The spread is wide. The slowest run (4,396 rec/s) was the first run of its set, and publishing its input also took
14.7 s instead of the usual 5.5 to 6.8 s. That points at the broker warming up new streams, not at the validator.
The earlier figures (4,943, 6,439 and 8,185 rec/s) were measured while the live pipeline was running, and fall in
the same range.

## Where the time goes

One 100,000-record run was timed per phase by wrapping the validator's own functions. Its wall time was 11.19 s
(8,937 rec/s):

| Phase | Seconds | Share |
|---|---|---|
| Publish to the clean and DLQ streams, including confirms (`_publish`) | 6.78 | 61% |
| Decode and rules (`validate_batch`) | 3.49 | 31% |
| of which the pyarrow rules (`rules.evaluate`) | 2.07 | 18% |
| Postgres commit (`_commit`, every 1 s or 10,000 records) | 0.19 | 2% |
| Waiting for deliveries, loop overhead | 0.73 | 6% |

The process used 9.75 s of CPU across all its threads in those 11.19 s. So it ran on one core for about 87% of the
time, and was limited by CPU under the Python GIL, not by waiting on the broker or the database.

cProfile of the first run's validation, top 10 by cumulative time. Paths are trimmed. pika's I/O thread shows up in
this profile, so the cumulative times add up to more than the 24.7 s of wall time. Use the phase table above for
shares.

```
   ncalls  cumtime  function
     4438   38.506  select_connection.py:1250(poll)            pika I/O loop
   100004   25.564  rmq.py:97(consume)
        1   24.659  drill.py:202(validate)
        1   24.618  validator.py:306(run)
   204094   22.004  queue.py:154(get)
   100000   20.111  thread_safe_connection.py:1169(basic_publish)
     4438   17.697  select.epoll.poll
      106   13.631  validator.py:272(_publish)
      212   12.913  rmq.py:175(publish_batch)
   100113   12.584  thread_safe_connection.py:2921(_schedule_unchecked)
```

By own time, the top entries are pika's pure-Python AMQP code: `encode_short_string` (1.0 million calls),
`encode_value` and `encode_table`, which encode the 8 headers on each published message; one `socket.send` per
message; and `decode_frame` for the 300,000 incoming frames. `wire.decode`, the validator's own fastavro call, takes
about 1.1 s.

## Change made: none

The bar was a 1.5x speed-up on the median without changing behaviour. The numbers rule out every candidate:

- Decode and rules take 3.49 s. Even at zero cost they would give 11.19 / 7.70 = 1.45x, which is under the bar.
  Building the rules table from only the ruled columns could save part of the 2.07 s, about 1.15x at best.
- Commits take 0.19 s, so committing less often gains nothing.
- Publish batching is already at the design's limit: 1,000 records per batch and one confirm wait per stream per
  batch.
- The remaining 61% is pika encoding headers and frames, and sending one socket write per message, on the same core.
  Cutting it by more than half means removing headers, which `docs/interfaces.md` requires, or changing the client
  library.

## What limits throughput now

One CPU core under the GIL, shared by pika's I/O thread and the validator thread. Most of that core goes to pika
encoding about 100,000 published messages and decoding the incoming deliveries in pure Python. A faster validator
needs a different broker client (a C-backed AMQP client, or the RabbitMQ stream protocol), or the work split across
processes. Either is a design decision for the stack, not a local fix.

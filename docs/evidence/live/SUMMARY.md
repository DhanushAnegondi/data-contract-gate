# Live run summary

Source: Wikimedia EventStreams `recentchange`, live. Run window 2026-12-14 03:06:48Z to 05:22:12Z (2 h 15 min).
Machine: AMD EPYC, 8 logical cores, 16 GB RAM, Docker Compose on one host. Every number below comes from the
file named next to it, which holds the command and its verbatim output.

| Claim | Number | File |
|---|---|---|
| Stack up, both contract versions registered | `make up` exit 0; register exit 0 for v1 and v2 | preflight.txt |
| Every checked raw offset has one outcome: clean or dead letter | 265,403 read; 265,397 clean; 6 dead letters (R008); 0 missing; exit 0 | reconcile.txt |
| Hours become final by event time | 02:00 partial (291 events, the run started at 02:59Z); 03:00 113,249; 04:00 112,269 | run-snapshots.txt |
| Quality checks | 7 of 7 pass inside the app image | dq.txt |
| The daily job refuses a day that is not closed | exit 2; 0 rows compared | daily.txt |
| A field removed without a default blocks the pull request | gate exit 1 (REG, RES, S06); 6 consumers named | drill-field-removed.txt |
| A reused Protobuf field number blocks; reserving it passes | exit 1, then exit 0 | drill-proto-number-reuse.txt |
| Registry outage: cached schemas let validation continue | 107 live records committed during a 3.2 s stop; an uncached lookup failed with `RegistryUnavailable`; registry healthy after | drill-registry-outage.txt |
| Semantic break (timestamps in milliseconds) | 1,224 dead letters (R006); the validator paused and recorded a page-severity alert for the contract owner | drill-semantic-break.txt |
| Replay of 10,000 dead letters after the fix | 10,000 published once; a second run publishes 0 | drill-replay-10k.txt |
| Expand and contract: v2 through the translator | 276,000 records on rc.v2.clean, 0 translator dead letters; sunset-check exit 0 | drill-expand-contract.txt |
| Gate run time on a two-commit change | 0.447 / 0.484 / 0.504 s (min / median / max of 5) | gate-timing.txt |
| Validator throughput with 1% bad records | 4,943 / 6,439 / 8,185 records/s (3 runs of 100,000; the live pipeline ran at the same time) | perf.txt |
| Latency from producer to validator commit, live | p50 515 ms, p99 1,009 ms (from producer batch encoding to validator commit; see the correction note in perf.txt) | perf.txt |
| An independent recompute from the raw stream matches the hourly mart | 399 of 399 (wiki, hour) rows equal on all 6 measures; 0 mismatches | recompute.md |
| No raw editor names found in the scanned Postgres values or landing files | 0 hits in 85,377 Postgres text values and 142 Parquet files | pii-check.txt |

Not proven in this run:
- Daily mart on live data: the run day was not closed (the guard refused it, as designed). The daily job is
  tested on fixtures, where its distinct-editor count equals an exact Python set count.
- v1 retirement: the sunset date is 2027-03-14.
- The throughput target in the specification (50,000 records/s) is not reached on this machine.

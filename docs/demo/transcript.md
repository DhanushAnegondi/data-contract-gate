# Demo transcript

Command, from the repository root on the running stack (`make up`, `make migrate`, `make register` and `make run` done):

```bash
bash scripts/demo.sh 2>&1
```

| Field | Value |
|---|---|
| Revision | `bfee720` (`scripts/demo.sh` and `Makefile` uncommitted at run time; committed unchanged with this file) |
| Start (UTC) | 2026-12-14T05:53:31Z |
| End (UTC) | 2026-12-14T05:53:37Z |
| Total run time | 6 s |
| Exit code | 0 |
| Environment | local Docker on one host: RabbitMQ 4.4.1 streams, Apicurio Registry 3.4.0, postgres:17.12; live Wikimedia EventStreams feed |

Full output, unedited (home path replaced by `<repo>`; nothing else changed):

```text
== 1. contract gate: a breaking change, then a fixed change
breaking change: head drops field bot (no default)
  contractgate check: breaking, 3 findings, exit 1
  findings: REG,RES,S06
  consumers named: freshness-monitor,hourly-aggregate,lander,spark-daily,translator-v2,wiki-trends-dashboard
  gate exit=1 (expected 1)
fixed change: head adds optional field edit_count (default null)
  contractgate check: pass, 0 findings, exit 0
  findings: none
  consumers named: 
  gate exit=0 (expected 0)
== 2. live counts from the validator commit table (rc.raw in, rc.clean out, rc.dlq)
 rc_raw_read | rc_clean | rc_dlq | next_raw_offset | commits 
-------------+----------+--------+-----------------+---------
      326652 |   326645 |      7 |          326652 |    9508
(1 row)

== 3. reconcile the newest 20,000 rc.raw offsets (inside the app image)
reconcile [306652, 326652): read 20000, clean 20000, dlq 0, missing [], both [], extra [], uncovered [], overlap [], ledger n_in 20000
reconcile exit=0
== 4. newest final hour in mart.wiki_hourly: top 5 wikis
          hour          |     wiki     | events | edits | new_pages | bot_events | distinct_editors 
------------------------+--------------+--------+-------+-----------+------------+------------------
 2026-12-14 04:00:00+00 | commonswiki  |  42645 | 22471 |       123 |      29374 |              246
 2026-12-14 04:00:00+00 | wikidatawiki |  23953 | 23503 |       307 |       7192 |              313
 2026-12-14 04:00:00+00 | enwiki       |  14171 |  8206 |       225 |       4007 |             1417
 2026-12-14 04:00:00+00 | zhwiktionary |   4606 |     5 |       391 |       3773 |                3
 2026-12-14 04:00:00+00 | mgwiktionary |   4127 |     7 |       914 |       4127 |                1
(5 rows)

== 5. dqkit run (inside the app image)
pass error commit_overlaps 0
pass warn daily_stale 0
pass warn dlq_untriaged_age 0
pass warn hour_not_final 0
pass error hourly_sanity 0
pass error hourly_vs_daily 0
pass error landing_files_exist 0
dqkit exit=0
== 6. obskit alerts still open
 at | check_id | severity | subject | owner | message 
----+----------+----------+---------+-------+---------
(0 rows)

 open_alerts | alerts_ever 
-------------+-------------
           0 |           3
(1 row)

DEMO OK
```

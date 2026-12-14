# ADR 0001: compatibility mode per subject

Status: proposed (2026-12-14; amended twice after design review). One-way door: a looser mode lets versions in that a stricter mode
would reject, and those versions cannot be taken back out of retention.

## Context
Subject `wiki.recentchange.v1` has 5 declared consumers on unknown upgrade schedules (`consumers.yaml`), and data is
read again from 7 days of stream retention and 35 days of landing files. Facts:
- Transitive modes compare with all versions [A2.7]; plain FULL accepted v3 that cannot read v1 data [P1.2].
- The check against `versions/latest` ignores the transitive level; the check against `versions` honours it [P1.1].
- The global default is NONE [P1.3]; with no rule, registration enforces nothing [A3.4].

## Decision
- Every subject gets its rule explicitly with `PUT /config/{subject}` [A2.5] before any check or registration; the gate
  never relies on the global level.
- Shared subjects (more than one consumer, or read from retention): FULL_TRANSITIVE. Today: `wiki.recentchange.v1`,
  `wiki.recentchange.v2`.
- A subject with exactly one consumer that never replays may use BACKWARD_TRANSITIVE (spec decision); none exists now.
- The gate checks `POST /compatibility/subjects/{subject}/versions` (all versions), never `/latest`. Apicurio applies
  a non-transitive mode to every version it holds, so for a non-transitive mode the gate seeds only the latest prior
  version into its throwaway registry.
- History and prior versions are keyed by registry subject, not by directory; two directories may not declare the same
  subject (enforced from the next gate release).
- The gate reads the mode from the base contract; a downgrade in place is a breaking finding (S07).
- Under FULL_TRANSITIVE any change to a field's accepted domain (in_set, nullability, range, length, regex, a rule
  added or removed), in either direction, is breaking in place (design section 6, S01).
- A change that fails goes to a new major version on a new subject and stream (design section 7).

## Alternatives
- BACKWARD: consumers upgrade first; the lander would read old data, but a lagging consumer breaks on new data. Rejected
  for shared subjects.
- FULL (non-transitive): the three-version bug of [P1.2]. Rejected.
- NONE plus semantic diff only: the gate would miss reader-writer resolution errors. Rejected.

## Consequences
Adding a field needs a default; removing a field needs it to have had a default; int to long fails (one-way promotion
[A5.4]). Every such change ships as v2. Reverse trigger: a subject drops to one consumer with no replay need, then
BACKWARD_TRANSITIVE for that subject only, shipped as a new major (S07 blocks the downgrade in place).

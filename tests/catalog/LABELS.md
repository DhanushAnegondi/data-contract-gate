# Catalog labels (frozen, M1.2b, run_id 2026-12-14-M1.2b)

60 cases: 30 breaking, 30 safe; Avro 40 (20/20), Protobuf 20 (10/10). Labels derive from design s6 step 8 (S01..S07), the Avro 1.12 resolution rules (docs/sources/avro.md A5),
buf `breaking.use: [FILE]` (A7) and the Apicurio probes (docs/evidence/m0-probes.md); never from gate code. `expect_check` is the check that must fire for a breaking case
and the check the case exercises for a safe one (it must stay quiet). Other checks may co-fire on a breaking case (noted in the why); a safe case fires nothing.
Machine verdict: Avro head is posted to a throwaway Apicurio 3.4.0 subject `m12b-<id>` (mode = base contract's compatibility, priors registered in order, head checked against all versions);
Protobuf head runs `buf breaking . --against <prior>` for every prior with `breaking.use: [FILE]`. Cases in the holdout block are not in `cases/`.

## Machine vs hand

- DISAGREEMENT `proto-buf-field-deleted-reserved` (holdout): hand safe, buf FILE breaking (`Previously present field "12" ... was deleted`, rule FIELD_NO_DELETE: FILE flags any delete, reserved or not, A7.4).
  Resolution: the spec decides, label stays safe (design s6 step 7 "`reserved 7;` fixes it"; deleting with number and name reserved is the wire-safe pattern). The gate must run buf with
  `except: [FIELD_NO_DELETE]` (keep the reservation rules RESERVED_*_NO_DELETE) or the lead rules the design wrong and relabels before scoring. Same buf rule makes `proto-s06-field-deleted-reserved-consumer-reads` and `proto-buf-field-deleted-no-reserved` breaking; the first rests on S06 anyway.
- EXPECTED BLIND SPOT, not a disagreement: 18 breaking cases where the registry or buf says safe because the change is only in contract.yaml or in a default/logicalType/mode the tool does not compare
  (avro: S01 in_set x2, range x2, S02, S03, S04 x2, S05 x2, S06, S07; protobuf: S01 x3, S02, S03, S07). The semantic diff exists for exactly these; the spec rules decide.
- Agreeing on the compatibility checks: all 6 Avro REG/RES breaking cases, both nullability cases (registry also breaking), all 3 breaking Protobuf BUF cases, and every other safe case.
- Trap evidence: `avro-reg-trap-default-dropped` and `avro-reg-sol-readd-as-string` pass a `versions/latest` check (`is_compatible: true`) and fail the all-versions check, as in probe P1.
- Co-firing: `avro-reg-trap-default-dropped` also S04 (default removed vs v2); `avro-s01-nullability-*` also REG; `avro-reg-int-to-long` also RES; `avro-res-*` also REG (registry flags both).

## Rows

| id | format | label | expect_check | machine verdict | why (rule it rests on) |
|---|---|---|---|---|---|
| avro-reg-int-to-long | avro | breaking | REG | registry: breaking | namespace int -> long. Avro 1.12 5.4 promotes int->long one way: a v1 reader (int) cannot read long data, so FULL fails; RES witness also fires. |
| avro-reg-trap-default-dropped | avro | breaking | REG | registry: breaking | 3-version FULL_TRANSITIVE trap (probe P1.2): v2 adds edit_flags with default, head drops that default. head vs v2 is compatible, head vs v1 is not (reader needs the field, v1 writer lacks it). Latest-only check passes. S04 also fires. |
| avro-reg-field-removed-no-default | avro | breaking | REG | registry: breaking | shard (int, no default, read by no consumer) removed. Avro 5.2: a v1 reader without a default cannot read head data that lacks the field, so FULL fails. |
| avro-res-enum-symbol-added-no-default | avro | breaking | RES | registry: breaking | Enum symbol CATEGORIZE added, no enum default. Avro 5.5: a v1 reader meets an unknown writer symbol and errors (forward break). |
| avro-res-union-branch-added | avro | breaking | RES | registry: breaking | user union gains an int branch. Avro 5.7: a v1 reader union has no branch for int, so data written with it fails (forward break). |
| avro-s01-in-set-removed | avro | breaking | S01 | registry: safe (blind to contract.yaml) | R003 loses the value 'external'. The accepted domain shrinks; v1 data holding it is now rejected (design s6 step 8 S01, Sol 1). |
| avro-s01-in-set-added | avro | breaking | S01 | registry: safe (blind to contract.yaml) | R003 gains 'import'. Widening the domain is breaking in place under FULL_TRANSITIVE: v1 consumers never saw the value (S01, either direction). |
| avro-s01-nullability-tightened | avro | breaking | S01 | registry: breaking | edit_comment ['null','string'] -> string. Nullability is part of the accepted domain (S01); REG also fires (null no longer readable by head). |
| avro-s01-nullability-loosened | avro | breaking | S01 | registry: breaking | edit_tag string -> ['null','string']. Loosening is breaking too (S01 either direction); REG also fires (v1 string reader cannot read null). |
| avro-s01-range-narrowed | avro | breaking | S01 | registry: safe (blind to contract.yaml) | R004 namespace between -2..32767 -> -2..1000. Schema unchanged, so only the semantic diff sees it. |
| avro-s01-range-widened | avro | breaking | S01 | registry: safe (blind to contract.yaml) | R004 namespace between -2..32767 -> -2..65535. Widening is breaking in place (S01); schema unchanged. |
| avro-s02-key-set-changed | avro | breaking | S02 | registry: safe (blind to contract.yaml) | wiki becomes primaryKey position 2 next to event_id: the grain changes (S02 key fields, set or order). Schema unchanged. |
| avro-s03-logicaltype-added | avro | breaking | S03 | registry: safe (blind to contract.yaml) | timestamp long -> long with logicalType timestamp-millis while the contract unit stays s. Registry compatibility ignores logical types (S03 Avro logicalType, Sol 2). |
| avro-s04-default-added | avro | breaking | S04 | registry: safe (blind to contract.yaml) | shard (no default) gains default 0. Compatible for REG (loosens readers) but S04 flags a default added to an existing field. |
| avro-s05-latency-loosened | avro | breaking | S05 | registry: safe (blind to contract.yaml) | SLA latency 5 m -> 15 m. A promise-only SLA loosened (S05); no rule reads it. |
| avro-s05-availability-loosened | avro | breaking | S05 | registry: safe (blind to contract.yaml) | SLA timeOfAvailability H+75m -> H+120m, a later promise (S05, Neon 11). |
| avro-reg-nullable-field-added | avro | safe | REG | registry: safe | rev_id ['null','long'] default null added; the null default covers old writers. |
| avro-reg-field-doc-edit | avro | safe | REG | registry: safe | doc text of title changed; docs are not part of resolution (Avro 5). |
| avro-reg-two-adds-transitive | avro | safe | REG | registry: safe | Transitive twin of the trap: v2 adds edit_flags default 0, head adds revert_flag default false. head resolves with v1 and v2. |
| avro-res-enum-symbols-reordered | avro | safe | RES | registry: safe | Same symbols, new order. Avro enum resolution is by name, not position. |
| avro-res-fields-reordered | avro | safe | RES | registry: safe | bot and minor swap positions. Avro 5.1: fields match by name, order may differ. |
| avro-s01-description-edit | avro | safe | S01 | registry: safe | description.purpose and a field description reworded; no domain change (safe list, Sol 1). |
| avro-s01-owner-edit | avro | safe | S01 | registry: safe | A second team member added; owner members are on the safe list. |
| avro-s01-tags-added | avro | safe | S01 | registry: safe | Top-level tags added; tags are on the safe list. |
| avro-s02-key-description-edit | avro | safe | S02 | registry: safe | event_id description reworded; primaryKey and position unchanged. |
| avro-s03-new-field-with-unit | avro | safe | S03 | registry: safe | length_delta ['null','long'] default null with unit byte is new; no existing unit or logicalType changes. |
| avro-s04-field-doc-edit-default-kept | avro | safe | S04 | registry: safe | user keeps default null; only its doc changes. |
| avro-s04-record-doc-edit | avro | safe | S04 | registry: safe | Record doc rewritten; every field default untouched. |
| avro-s05-availability-tightened | avro | safe | S05 | registry: safe | SLA timeOfAvailability H+75m -> H+60m: earlier availability. |
| avro-s06-unread-field-removed | avro | safe | S06 | registry: safe | revision_note (default '', no consumer) removed. Compatible and no consumer reads it. |
| avro-s06-consumer-added | avro | safe | S06 | registry: safe | Only consumers.yaml gains a consumer; adding a reader changes impact, not the contract. |
| avro-s07-mode-upgraded-full-to-transitive | avro | safe | S07 | registry: safe | compatibility FULL -> FULL_TRANSITIVE: stricter, not a downgrade. |
| avro-s07-mode-upgraded-backward-to-full | avro | safe | S07 | registry: safe | compatibility BACKWARD -> FULL: stricter. |
| proto-buf-field-deleted-no-reserved | protobuf | breaking | BUF | buf FILE: breaking | edit_note = 12 deleted, number and name not reserved. buf FILE: field delete (A7.4); the number can be reused. |
| proto-buf-number-reused-different-type | protobuf | breaking | BUF | buf FILE: breaking | v1 edit_note string = 12; v2 deletes it and reserves 12; head reuses 12 as int32 edit_count and drops the reservation. head vs v1 changes type, head vs v2 drops a reservation. |
| proto-s01-rule-removed | protobuf | breaking | S01 | buf FILE: safe | R005 (title length) removed: a rule removed changes the accepted domain (S01). Proto file unchanged. |
| proto-s03-unit-changed | protobuf | breaking | S03 | buf FILE: safe | timestamp unit s -> ms in the contract; field type unchanged (S03 unit). |
| proto-s06-field-deleted-reserved-consumer-reads | protobuf | breaking | S06 | buf FILE: breaking | minor = 8 deleted with number and name reserved, but lander and translator-v2 read it (S06). buf FILE also flags the delete, see LABELS. |
| proto-s07-mode-downgrade | protobuf | breaking | S07 | buf FILE: safe | compatibility FULL_TRANSITIVE -> BACKWARD (ADR 0001). Proto file unchanged. |
| proto-buf-field-added-new-number | protobuf | safe | BUF | buf FILE: safe | edit_summary = 12 added with a never-used number; additive. |
| proto-buf-enum-value-added | protobuf | safe | BUF | buf FILE: safe | enum ChangeKind gains CHANGE_KIND_NEW = 2. Adding a value deletes nothing. |
| proto-buf-message-added | protobuf | safe | BUF | buf FILE: safe | A new message Editor is added to the file; nothing existing changes. |
| proto-buf-declaration-order-changed | protobuf | safe | BUF | buf FILE: safe | bot and minor declared in the other order; numbers and types untouched, wire identical. |
| proto-buf-reserved-range-added | protobuf | safe | BUF | buf FILE: safe | `reserved 100 to 110;` added with no field removed. |
| proto-buf-comment-only | protobuf | safe | BUF | buf FILE: safe | Comments added; the parsed descriptor is identical. |
| proto-s01-description-edit | protobuf | safe | S01 | buf FILE: safe | A field description reworded; safe list. |
| proto-s05-latency-tightened | protobuf | safe | S05 | buf FILE: safe | SLA latency 5 m -> 3 m. |
| proto-s07-mode-upgraded | protobuf | safe | S07 | buf FILE: safe | compatibility BACKWARD -> FULL_TRANSITIVE. |

## HOLDOUT ROWS (12): strip everything from this line down before the builder reads this file; case dirs live in build-notes/data-contract-gate/catalog-holdout/

| id | format | label | expect_check | machine verdict | why (rule it rests on) |
|---|---|---|---|---|---|
| avro-reg-sol-readd-as-string | avro | breaking | REG | registry: breaking | Sol 5: v1 has edit_size int default 0, v2 drops it, head re-adds edit_size as string default ''. head vs v2 is compatible; head vs v1 conflicts on the type, so only an all-versions check catches it. |
| avro-s04-default-flipped | avro | breaking | S04 | registry: safe (blind to contract.yaml) | edit_count default 0 -> 1. Avro compatibility ignores default values, but resolved records differ for old writers (S04 default changed). |
| avro-s06-field-removed-consumer-reads | avro | breaking | S06 | registry: safe (blind to contract.yaml) | minor (default null) removed. Avro compatibility passes (default covers it) but lander and translator-v2 read minor (S06, Sol 2). |
| avro-s07-mode-downgrade | avro | breaking | S07 | registry: safe (blind to contract.yaml) | compatibility FULL_TRANSITIVE -> FULL (ADR 0001). Schema unchanged. |
| avro-reg-field-added-with-default | avro | safe | REG | registry: safe | edit_summary string default '' added, no rule, no consumer. Avro 5.2 + 5.3: both directions resolve. |
| avro-res-enum-symbol-added-with-default | avro | safe | RES | registry: safe | Enum has default EDIT in v1; head adds CATEGORIZE. Avro 5.5: an old reader maps the unknown symbol to its default. |
| avro-s05-latency-tightened | avro | safe | S05 | registry: safe | SLA latency 5 m -> 3 m: a stronger promise, no consumer loses anything. |
| proto-buf-int32-to-int64-same-wire | protobuf | breaking | BUF | buf FILE: breaking | namespace int32 -> int64: same varint wire type, but buf FILE has FIELD_SAME_TYPE (strictest category, A7.2). The naive wire-compatible reading says safe. |
| proto-s01-in-set-mixed | protobuf | breaking | S01 | buf FILE: safe | R003 loses 'external' and gains 'import': set size equal, mixed direction. Any domain change is breaking (S01). |
| proto-s01-range-shifted | protobuf | breaking | S01 | buf FILE: safe | R004 -2..32767 -> 0..40000: narrowed at the low end, widened at the high end. Mixed direction, breaking. |
| proto-s02-key-order-swapped | protobuf | breaking | S02 | buf FILE: safe | Composite key (event_id, wiki) becomes (wiki, event_id): same set, positions swapped (S02 key order). |
| proto-buf-field-deleted-reserved | protobuf | safe | BUF | buf FILE: breaking | edit_note = 12 deleted with `reserved 12;` and `reserved "edit_note";`, no consumer reads it (A7.4, design s6 step 7: reserved fixes it). |

# Held-back catalog (12 cases, scored once)

Written from the rules in docs/design.md section 6, the Avro 1.12 resolution rules and the buf FILE rules, without
reading the gate code, and kept out of the repository until the gate was scored on them. Score:
docs/evidence/catalog/README.md. Reproduce: `uv run python -m contractgate catalog tests/catalog/heldback --out <dir>`.

| id | format | label | expect_check | why |
|---|---|---|---|---|
| avro-reg-transitive-readd-wrong-type-v1-only | avro | breaking | REG | 3 versions. v1 has revision_note string default ''; v2 removes it (A5.2/A5.3, compatible); head re-adds it as int default 0. head vs v2 resolves, head vs v1 does not (string vs int, no promotion, A5.4). Latest-only check passes, all-versions fails (design s6 step 5). |
| avro-reg-union-branch-reorder | avro | safe | REG | edit_ref ['null','string','long'] -> ['null','long','string'], default null still first. Union resolution maps each writer branch to the first matching reader branch by type (A5.7), position is irrelevant. Must stay quiet, including on the contract physicalType string change (S01 domain unchanged). |
| avro-reg-alias-rename-consumed-field | avro | breaking | REG | bot -> is_bot with aliases ['bot']. Alias helps only the head reader (A5.1, "optionally"); a v1 reader needs bot with no default and the head writer has none (A5.2): FULL fails. S06 co-fires (lander, hourly-aggregate, spark-daily, translator-v2 read bot). |
| avro-reg-fixed-size-changed | avro | breaking | REG | edit_digest fixed Digest 16 -> 32 bytes. Avro 1.12 schema resolution: "both schemas are fixed whose sizes and (unqualified) names match" (https://avro.apache.org/docs/1.12.0/specification/#schema-resolution; not in docs/sources/avro.md, fetched 2026-12-14). Neither direction resolves despite the default. |
| avro-s05-dlqtriage-loosened | avro | breaking | S05 | SLA dlqTriage 1 d -> 3 d: later triage is a loosened promise-only SLA (s6 step 8 S05 names dlqTriage). Schema unchanged. |
| avro-s06-consumer-declared-then-field-dropped | avro | breaking | S06 | 3 versions. v1 revision_note (default '') unread; v2 changes only consumers.yaml (audit-export reads it); head drops the field and trims the consumer's list. REG compatible (A5.2), S06 fires: field removed that a base consumer reads (s6 step 8 S06, step 9 base union). Twin of avro-s06-unread-field-removed. |
| avro-s05-allowed-lateness-tightened | avro | safe | S05 | SLA allowedLateness 10 m -> 5 m: hours close earlier, a stronger promise. S05 fires only on loosening. Not maxLateness (R008, S01). |
| avro-res-enum-symbol-added-with-default | avro | safe | RES | EditKind gains CATEGORIZE and declares enum default EDIT: a v1 reader substitutes the default (A5.5). Safe twin of avro-res-enum-symbol-added-no-default. |
| proto-buf-fields-moved-into-oneof | protobuf | breaking | BUF | edit_note = 12, bot_note = 13 move from plain fields into a new oneof. buf FILE contains FIELD_SAME_ONEOF (https://buf.build/docs/breaking/rules, categories FILE, PACKAGE ...; not in docs/sources/buf.md). The gate removes only FIELD_NO_DELETE from the set, so it still fires. |
| proto-buf-json-name-explicit-default | protobuf | safe | BUF | event_id gains [json_name = "eventId"], equal to the name protoc derives, so the descriptor json_name is identical and FIELD_SAME_JSON_NAME (FILE) stays quiet. Any other value would be breaking under FILE; this is the no-op spelling. |
| proto-buf-new-oneof-new-fields | protobuf | safe | BUF | New oneof edit_target with new fields 12 and 13 (never used). FIELD_SAME_ONEOF judges only fields present in both versions; nothing moves, is deleted or reused. |
| proto-buf-optional-field-added | protobuf | safe | BUF | proto3 `optional int64 revision_id = 12`, new number. The synthetic oneof belongs to the new field; no FILE rule flags an added field. |

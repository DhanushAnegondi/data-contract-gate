# Catalog run 1 (2026-12-14, main at e625d8e, 48 repo + 12 holdout cases)

```
catalog: {'tp': 18, 'tn': 15, 'fp': 1, 'fn': 0, 'errors': 26}, breaking cases missing their expect_check: ['avro-s01-range-widened', 'avro-s04-default-flipped', 'proto-buf-field-deleted-no-reserved', 'proto-buf-int32-to-int64-same-wire', 'proto-buf-number-reused-different-type', 'proto-s01-in-set-mixed', 'proto-s01-range-shifted', 'proto-s01-rule-removed', 'proto-s02-key-order-swapped', 'proto-s03-unit-changed', 'proto-s06-field-deleted-reserved-consumer-reads', 'proto-s07-mode-downgrade']
```

26 errors: 20 Protobuf lint failures (gate .proto parser drops the proto3 'optional' label) and 6 scorer crashes (empty git error). Not tuned: this is the first score of the frozen labels.

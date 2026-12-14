# Catalog scores

The gate is scored on labeled schema changes. A label comes from the rules in `docs/design.md` section 6, the
Avro 1.12 resolution rules and the buf `FILE` rules, never from gate output.

| Set | Cases | Breaking caught | Safe passed | False pass | False block | Errors | Gate commit |
|---|---|---|---|---|---|---|---|
| Development (`tests/catalog/cases`) | 48 | 22 / 22 | 26 / 26 | 0 | 0 | 0 | 3f059b2 |
| Held back, scored once | 12 | 6 / 6 | 6 / 6 | 0 | 0 | 0 | 3f059b2 |

- Development set: the gate was fixed against these cases, so this score shows coverage, not generalization.
  `dev-score.json` is the scorer output.
- Held-back set: 12 cases written separately from the gate code and kept out of the repository until this run.
  It was scored once, with no gate change before the result was recorded. One case (an enum symbol added with a
  default) repeats a change the gate was tested on before, so the unseen part is 11 cases, 11 correct.
  `holdout-score.json` is the scorer output.
- `run1.md` is the first development run, before the fixes (26 errors). It is kept to show where the gate started.

Reproduce: `REGISTRY_URL=http://localhost:8080/apis/ccompat/v7 uv run python -m contractgate catalog tests/catalog/cases --out <dir>`.

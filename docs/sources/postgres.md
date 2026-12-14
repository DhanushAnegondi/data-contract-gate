# Source cards: PostgreSQL 17 (R5)
Fetched 2026-12-14. Docs version: PostgreSQL 17 (17.12 Documentation). Quotes byte-verified by curl.

### pg-1 ON CONFLICT DO UPDATE and EXCLUDED
claim: ON CONFLICT (cols) DO UPDATE can read the existing row by table name and the proposed row via EXCLUDED.
url: https://www.postgresql.org/docs/17/sql-insert.html
version: 17.12
fetched: 2026-12-14
quote: "to the row proposed for insertion using the special excluded table."
note: Full sentence: "The SET and WHERE clauses in ON CONFLICT DO UPDATE have access to the existing row using the table's name (or an alias), and to the row proposed for insertion using the special excluded table."

### pg-2 atomicity
claim: Upsert is atomic: insert or update, even under high concurrency.
url: https://www.postgresql.org/docs/17/sql-insert.html
version: 17.12
fetched: 2026-12-14
quote: "ON CONFLICT DO UPDATE guarantees an atomic INSERT or UPDATE outcome; provided there is no independent error, one of those two outcomes is guaranteed, even under high concurrency."

### pg-3 conflict target
claim: conflict_target is one or more index columns/expressions with an optional predicate, inferred to a unique index.
url: https://www.postgresql.org/docs/17/sql-insert.html
version: 17.12
fetched: 2026-12-14
quote: "it consists of one or more index_column_name columns and/or index_expression expressions, and an optional index_predicate."
note: WebFetch extract.

### pg-4 Docker image tag
claim: Docker Official Image `postgres:17` (currently 17.12; also 17-alpine, 17-bookworm, 17-trixie).
url: https://hub.docker.com/_/postgres
version: 17.12
fetched: 2026-12-14
quote: "`17.12`, `17`, `17.12-trixie`, `17-trixie`" (tag list, WebFetch extract)
note: hub.docker.com is not on the skill allowlist (docs.docker.com is); it is Docker's own registry page, flagged for the lead to approve. Pin `postgres:17.12` for reproducibility.

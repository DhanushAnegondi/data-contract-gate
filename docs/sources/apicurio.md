# Source cards: Apicurio Registry (claims A1, A2, A3)

Run: 2026-12-14-M0.2a. Fetched 2026-12-14. Doc version read: Apicurio Registry 3.4.x
(https://www.apicur.io/registry/docs/ redirects to .../apicurio-registry/3.4.x/index.html; a 3.5.x tree is linked from the
3.4.x index but is not the default target, so 3.4.x is treated as current stable docs).
Base URL below: B = https://www.apicur.io/registry/docs/apicurio-registry/3.4.x/getting-started
Fetch method: curl of the public page, text extracted, quotes copied from the extracted text.

## A1 image, tag, PostgreSQL storage

### A1.1 one image for all storage variants
claim: Registry 3.x ships one container image, `apicurio/apicurio-registry`; storage is chosen by configuration.
url: B/assembly-installing-registry-docker.html
version: 3.4.x
fetched: 2026-12-14
quote: "All storage variants of Apicurio Registry 3.x now share the same container image of apicurio/apicurio-registry."

### A1.2 tag
claim: The docs name the tag only as a placeholder `VERSION`, example `latest-release`.
url: B/assembly-installing-registry-docker.html
version: 3.4.x
fetched: 2026-12-14
quote: "VERSION is the Apicurio Registry release version, for example, latest-release."
status: PARTIAL. UNSUPPORTED: a concrete current stable tag number. Pages checked: assembly-installing-registry-docker.html,
index.html, assembly-versioning-support-policy.html (nav only). The docs point to https://hub.docker.com/r/apicurio/apicurio-registry/tags
for tags; not read (not a docs domain). Pin the tag from a real pull in M-later and record it then.

### A1.3 PostgreSQL env vars
claim: PostgreSQL storage uses these env vars on the same image: storage kind, SQL kind, datasource url, username, password.
url: B/assembly-installing-registry-docker.html (section on PostgreSQL storage)
version: 3.4.x
fetched: 2026-12-14
quote: "APICURIO_STORAGE_KIND - The storage variant. Set this to sql."
quote: "APICURIO_STORAGE_SQL_KIND - The type of SQL database to use. Set this to postgresql."
quote: "APICURIO_DATASOURCE_URL - The database connection URL."
quote: "APICURIO_DATASOURCE_USERNAME, APICURIO_DATASOURCE_PASSWORD - The credentials for the PostgreSQL server."
example from same page: `-e "APICURIO_DATASOURCE_URL=jdbc:postgresql://postgres/apicurio-registry"`
note: the same page says "Quarkus automatically converts environment variables to configuration properties." (default storage is embedded H2 when unset).

### A1.4 does it create its own tables
claim: UNSUPPORTED as an explicit sentence. Pages checked: assembly-installing-registry-docker.html,
assembly-config-reference.html, assembly-configuring-the-registry.html, assembly-registry-high-availability.html,
assembly-upgrading-to-3-4.html. Indirect evidence only:
- config-reference lists `apicurio.sql.init`, type boolean, default `true`, description "SQL init" (since 2.0.0.Final).
- url: B/assembly-registry-high-availability.html, version 3.4.x, fetched 2026-12-14,
  quote: "The database user that runs the schema upgrade creates the new objects."
Do not write "the registry creates its tables on first start" in design.md without a real run showing the tables in `dcg-postgres`.

## A2 Confluent-compatible API

### A2.1 base path
claim: The ccompat API is served at /apis/ccompat/v7 (v8 also supported); point `schema.registry.url` there.
url: B/assembly-confluent-schema-registry-compatibility.html
version: 3.4.x
fetched: 2026-12-14
quote: "v7 /apis/ccompat/v7 Fully supported" (table row, version / endpoint / status)
quote: "schema.registry.url=http://my-registry:8080/apis/ccompat/v7"

### A2.2 lookup schema id, get by id
claim: POST /subjects/{subject} looks a schema up by content (returns the subject version and id); GET /schemas/ids/{id} gets by id.
url: B/assembly-confluent-schema-registry-compatibility.html
version: 3.4.x
fetched: 2026-12-14
quote: "lookup by content (POST /subjects/{subject})"
quote: "GET /schemas/ids/{id}"

### A2.3 register
claim: UNSUPPORTED as an exact path. The page lists "registration" under the Subjects API but never writes
`POST /subjects/{subject}/versions`. Pages checked: assembly-confluent-schema-registry-compatibility.html,
assembly-managing-registry-artifacts-api.html, assembly-using-kafka-client-serdes.html (3.0.x).
Nearest text, url same page: "Complete create, retrieve, update, and delete operations for subjects including listing, registration, lookup by content".
Verify the register path against a real call before the gate depends on it.

### A2.4 compatibility test endpoints
claim: Two compatibility-check endpoints exist, one for a given version and one for the subject's versions; both return `is_compatible`.
url: B/assembly-confluent-schema-registry-compatibility.html (section "Compatibility check response")
version: 3.4.x
fetched: 2026-12-14
quote: "The POST /compatibility/subjects/{subject}/versions/{version} and POST /compatibility/subjects/{subject}/versions endpoints return is_compatible."
note: `.../versions/latest` as the `{version}` value is not shown on the page. UNSUPPORTED: literal `latest`.

### A2.5 set compatibility
claim: PUT /config sets global level, PUT /config/{subject} sets subject level (stored as a COMPATIBILITY rule).
url: B/assembly-confluent-schema-registry-compatibility.html
version: 3.4.x
fetched: 2026-12-14
quote: "unless you explicitly configure a compatibility rule by using PUT /config or PUT /config/{subject}."
quote: "Global and subject-level compatibility configuration. Supports GET, PUT, and DELETE operations"

### A2.6 HTTP status on an incompatible register
claim (native API, documented): a violated rule returns HTTP 400 since 3.3.0; 409 only with a legacy flag.
url: B/assembly-intro-to-registry-rules.html
version: 3.4.x
fetched: 2026-12-14
quote: "If a rule is violated, Apicurio Registry returns HTTP error 400, and does not store the content."
quote: "To return HTTP error 409 instead, as before version 3.3.0, set apicurio.rest.legacy-error-codes.enabled to true."
status: UNSUPPORTED for the ccompat register endpoint specifically. The ccompat page's error table lists only
40401, 40402, 40403, 40408, 42201, 42203, 42206 and does not list 409 or an incompatible-schema code. Pages checked:
assembly-confluent-schema-registry-compatibility.html, assembly-intro-to-registry-rules.html. Probe with a real incompatible
register against the ccompat path and record the status before the gate branches on it.
Also documented: unprocessable schema on the check endpoint returns 422 ("the endpoint returns HTTP status 422").

### A2.7 transitive honoured
claim: Transitive modes compare against all existing versions, and the ccompat check endpoints apply the configured rules.
url: B/assembly-registry-compatibility-modes.html and B/assembly-intro-to-registry-rules.html
version: 3.4.x
fetched: 2026-12-14
quote: "The transitive modes (BACKWARD_TRANSITIVE, FORWARD_TRANSITIVE, and FULL_TRANSITIVE) compare the proposed schema against all existing versions"
quote: "The compatibility check endpoints of the Confluent-compatible API also apply the configured rules to the submitted schema without storing it."
note: DISABLED versions are skipped, DEPRECATED versions are compared ("versions in the DISABLED state are not compared, and versions in the DEPRECATED state are").

## A3 compatibility rule levels, scope, default

### A3.1 levels
claim: COMPATIBILITY rule values are NONE, BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FORWARD_TRANSITIVE, FULL, FULL_TRANSITIVE.
url: B/assembly-registry-compatibility-modes.html (Table 1)
version: 3.4.x
fetched: 2026-12-14
quote: "BACKWARD_TRANSITIVE Clients using the new artifact can read data that all previously added artifacts wrote."
quote: "FULL_TRANSITIVE The new artifact is both forward and backward compatible with all previously added artifacts."
quote: "NONE All compatibility checks are disabled."
note: also url B/assembly-rule-reference.html lists the same values for the COMPATIBILITY rule type.

### A3.2 global vs group vs artifact
claim: The rule can be set at artifact, group or global level; most specific wins, per rule type. Disable a higher-level rule by setting NONE below it.
url: B/assembly-registry-compatibility-modes.html
version: 3.4.x
fetched: 2026-12-14
quote: "You can configure the COMPATIBILITY rule at three levels."
quote: "To disable a rule inherited from a higher level, you must explicitly set the rule at the lower level to NONE."

### A3.3 how to set it
claim: Artifact rule is created by POST to the artifact's /rules path with ruleType and config; global rules use the admin/rules operations or the `apicurio.rules.global.<ruleName>` property.
url: B/assembly-rule-reference.html (artifact example) and B/assembly-intro-to-registry-rules.html (global)
version: 3.4.x
fetched: 2026-12-14
quote: "http://localhost:8080/apis/registry/v3/groups/my-group/artifacts/my-artifact/rules"
quote: "-d '{\"ruleType\": \"GOVERNANCE\", \"config\": \"BASIC\"}'"
(two lines of one curl example on the page)
quote: "Use the admin/rules operations in the REST API"
quote: "apicurio.rules.global.<ruleName>"
status: PARTIAL. The only curl example is for ruleType GOVERNANCE; COMPATIBILITY uses the same path and body shape (inferred, unverified).
UNSUPPORTED: the exact global path (`/apis/registry/v3/admin/rules`) is not written on the pages checked
(intro-to-registry-rules, rule-reference, managing-registry-artifacts-api). Verify with a real call.

### A3.4 check with no rule configured
claim: Native API with no COMPATIBILITY rule at any level and no default global rule: the rule type is not enforced (so a new version is accepted). The ccompat check endpoint instead defaults to BACKWARD.
url: B/assembly-intro-to-registry-rules.html
version: 3.4.x
fetched: 2026-12-14
quote: "Apicurio Registry does not enforce that rule type." (end of: if a rule type is configured at no level and no default global rule exists)
quote: "When no COMPATIBILITY rule is configured, they check only BACKWARD compatibility."
url: B/assembly-confluent-schema-registry-compatibility.html
quote: "Schema registration does not enforce this default unless you explicitly configure a compatibility rule"
note: so register with no rule = accepted; ccompat check with no rule = BACKWARD. Set the rule explicitly in the gate.

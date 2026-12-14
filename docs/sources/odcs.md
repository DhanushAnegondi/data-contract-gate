# Source cards: Open Data Contract Standard (claim A8)

Run: 2026-12-14-M0.2a. Fetched 2026-12-14. Doc version read: ODCS v3.2.0
(GitHub API: latest release tag v3.2.0, published 2026-09-08; docs site https://bitol-io.github.io/open-data-contract-standard/latest/ shows `apiVersion: v3.2.0`).
Domain note: bitol-io.github.io and github.com/bitol-io are the project's own docs and repo; not in the official-docs-only allow-list, add a row.
Fetch method: curl of the public page / raw file, text extracted, JSON parsed with python.
D = https://bitol-io.github.io/open-data-contract-standard/latest

### A8.1 current version
claim: Current version is v3.2.0.
url: D/fundamentals/
version: v3.2.0
fetched: 2026-12-14
quote: "Version of the standard used to build data contract. Default value is v3.2.0."

### A8.2 official JSON Schema file
claim: Schemas live in `schema/` of the repo. Pin `odcs-json-schema-v3.2.0.json` (rolling within the v3.2.0 line) or a dated snapshot; `-latest` is bleeding edge.
url: https://github.com/bitol-io/open-data-contract-standard/tree/main/schema
raw: https://raw.githubusercontent.com/bitol-io/open-data-contract-standard/main/schema/odcs-json-schema-v3.2.0.json
version: v3.2.0 (dated snapshots such as odcs-json-schema-v3.2.0-20261029.json exist)
fetched: 2026-12-14
quote: "Not suitable for production pinning — its content can shift under you." (about odcs-json-schema-latest.json; schema/README.md)
quote: "A frozen snapshot of odcs-json-schema-vX.Y.Z.json as it stood on the date YYYYMMDD (UTC committer date)."
url: D/ (index page)
quote: "The provided JSON schemas are companions to the standards (ODCS or ODPS), it means that they do not define the standards and may include bugs."
note: the website itself does not host the JSON file; the repo does. Dated snapshot is the byte-stable pin.

### A8.3 required top-level fields
claim: Required top-level keys are version, apiVersion, kind, id; `kind` is `DataContract`.
url: raw schema above (odcs-json-schema-v3.2.0.json, also odcs-json-schema-latest.json)
version: v3.2.0
fetched: 2026-12-14
quote: "required": ["version", "apiVersion", "kind", "id"] (parsed value of the top-level `required` key)
quote: "The kind of file this is. Valid value is `DataContract`."
quote: "A unique identifier used to reduce the risk of dataset name collisions, such as a UUID."
note: the `name` and `status` keys are optional in the schema.

### A8.4 schema properties
claim: Top-level `schema` is a list of objects (a table, a topic); each object has `properties` (a column or field). Both can carry `quality`.
url: D/schema/
version: v3.2.0
fetched: 2026-12-14
quote: "Properties are attributes of an object: a column in a table, a field in a payload, and so on."
quote: "A list of elements within the schema to be cataloged." (top-level `schema` description, JSON schema)
quote: "Objects are a structure of data: a table in a RDBMS system, a document in a NoSQL database, and so on."
example on page: `schema:` / `- name: tbl` / `logicalType: object` / `properties:` / `- name: txn_ref_dt` / `logicalType: date`

### A8.5 quality rules
claim: Quality rules sit in a `quality` array on a schema object or on a property (the JSON Schema defs SchemaObject and SchemaBaseProperty each define `quality`). Rule kinds are text, library, SQL, custom.
url: D/data-quality/ and D/schema/
version: v3.2.0
fetched: 2026-12-14
quote: "quality array Quality No List of data quality attributes."
quote: "SQL: An individual SQL query that returns a value that can be compared."
quote: "Library : A maintained library of commonly used quality metrics such as rowCount, nullValues, invalidValues, and more."
note: a top-level `quality` key is not in the properties list of the v3.2.0 JSON Schema (checked by parsing it).

### A8.6 slaProperties
claim: `slaProperties` is a top-level array of key/value entries (id, property, value, unit, element, driver, ...).
url: D/service-level-agreement/
version: v3.2.0
fetched: 2026-12-14
quote: "A list of key/value pairs for SLA specific properties. There is no limit on the type of properties."
example on page: `slaProperties:` / `- id: latency_4_days` / `property: latency` / `value: 4` / `unit: d`
note: `slaDefaultElement` and `slaProperties[].element` are marked deprecated since v3.1.0, removed in v4.0.0.

### A8.7 team / owner
claim: Ownership lives in the top-level `team` object (v3.1.0+); the array-of-members form is deprecated. There is no separate top-level `owner` key in the v3.2.0 JSON Schema.
url: D/team/ and the raw schema above
version: v3.2.0
fetched: 2026-12-14
quote: "team object Team No Object representing a team."
quote: "DEPRECATED: Array of team members. Use the Team object structure instead." (JSON Schema description of the legacy form)
note: Team object keys per the parsed schema: id, name, description, members, tags, customProperties, authoritativeDefinitions.

### A8.8 customProperties
claim: Top-level `customProperties` is a list of {property, value, ...} entries.
url: D/custom-other-properties/
version: v3.2.0
fetched: 2026-12-14
quote: "A list of key/value pairs for custom properties. Initially created to support the REF ruleset property."
quote: "The name of the key. Names should be in camel case–the same as if they were permanent properties in the contract."
example on page: `customProperties:` / `- property: refRulesetName` / `value: gcsc.ruleset.name`

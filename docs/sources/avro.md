# Source cards: Avro and Confluent wire format (claims A4, A5, A6)

Run: 2026-12-14-M0.2a. Fetched 2026-12-14. Fetch method: curl of the public page, text extracted.

## A4 Confluent wire format

### A4.1 magic byte and schema id
claim: Payload prefix is one version byte (0), then a 4-byte schema id, then the data; Avro data is binary encoding.
url: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
version: docs.confluent.io "platform/current" (Confluent Platform; page references up to 8.4, no single page version string)
fetched: 2026-12-14
quote: "Confluent serialization format version number, which is 0 when using the schema ID, the default."
quote: "4-byte schema ID as returned by Schema Registry."
quote: "The data for the specified schema format, such as binary encoding for Avro or Protocol Buffers."
note: the page calls byte 0 the "Version Byte"; the term "magic byte" is not used on the page (grep: no match for "magic").

### A4.2 big-endian
claim: The 4-byte schema id is big-endian.
url: same as A4.1
version: same as A4.1
fetched: 2026-12-14
quote: "The schema ID uses big-endian ordering, which is standard network byte order."

### A4.3 auto.register.schemas and use.latest.version
claim: auto.register.schemas controls whether the serializer registers the schema; use.latest.version applies only when auto-register is false and makes the serializer use the subject's latest version instead of deriving a schema.
url: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html
version: same as A4.1
fetched: 2026-12-14
quote: "auto.register.schemas: whether the serializer attempts to register the schema with Schema Registry."
quote: "use.latest.version: applies only when auto.register.schemas is false."
quote: "When use.latest.version is true, the serializer uses the latest version of the schema in the subject for serialization"
quote: "When auto.register.schemas is true, it overrides use.latest.version and latest.compatibility.strict."

## A5 Avro schema resolution

Doc version for all A5 cards: Apache Avro 1.12.0 specification (https://avro.apache.org/docs/1.12.0/specification/#schema-resolution).
The /docs/ index lists 1.12.0 as the newest release docs; /docs/current/ served a template placeholder (`++version++`), so 1.12.0 is used.
Fetched 2026-12-14.

### A5.1 matching by name and aliases
claim: Records match on the same unqualified name; aliases are an optional implementation feature that rewrites the writer schema using the reader's aliases.
url: https://avro.apache.org/docs/1.12.0/specification/#schema-resolution and #aliases
quote: "both schemas are records with the same (unqualified) name"
quote: "An implementation may optionally use aliases to map a writer’s schema to the reader’s."
quote: "the ordering of fields may be different: fields are matched by name."
note: aliases are "may optionally", so do not assume every library applies them.

### A5.2 reader field missing in writer
claim: Reader field absent from writer uses the reader default; without a default it is an error.
url: same as A5.1
quote: "if the reader’s record schema has a field that contains a default value, and writer’s schema does not have a field with the same name, then the reader should use the default value from its field."
quote: "if the reader’s record schema has a field with no default value, and writer’s schema does not have a field with the same name, an error is signalled."

### A5.3 writer-only fields
claim: Fields present only in the writer record are ignored.
url: same as A5.1
quote: "if the writer’s record contains a field with a name not present in the reader’s record, the writer’s value for that field is ignored."

### A5.4 promotions
claim: Allowed writer-to-reader promotions are int to long/float/double, long to float/double, float to double, string to bytes, bytes to string.
url: same as A5.1
quote: "int is promotable to long, float, or double"
quote: "long is promotable to float or double"
quote: "float is promotable to double"
quote: "string is promotable to bytes"
quote: "bytes is promotable to string"

### A5.5 enum symbol missing in reader
claim: Writer enum symbol not in reader enum resolves to the reader enum default if one exists, else error.
url: same as A5.1
quote: "if the writer’s symbol is not present in the reader’s enum and the reader has a default value, then that value is used, otherwise an error is signalled."

### A5.6 union default
claim: SUPPORTED WITH CORRECTION. The 1.12.0 spec does not say "must match the first branch". It says the default's type must match one element of the union, and that the default corresponds to the first schema that matches.
url: https://avro.apache.org/docs/1.12.0/specification/#schema-declaration (record field `default`)
quote: "Default values for union fields correspond to the first schema that matches in the union."
quote: "the type of the default value must match with one element of the union."
status: the strict form of the brief claim ("must match the first branch") is UNSUPPORTED on this page. Pages checked: avro.apache.org/docs/1.12.0/specification/. Convention only: put the default's branch first (e.g. ["null","string"] with default null).

### A5.7 union resolution
claim: Reader union: the first reader branch that matches the writer's schema is used; none match is an error.
url: same as A5.1
quote: "The first schema in the reader’s union that matches the writer’s schema is recursively resolved against it. If none match, an error is signalled."

## A6 fastavro

Doc version shown on the page: "fastavro 1.8.3 documentation" (https://fastavro.readthedocs.io/en/latest/). The hosted docs lag the package;
PyPI JSON reports package version 1.14.0 (PyPI is context only, not a docs card). Behaviour below is as documented for 1.8.3.
Domain note: fastavro.readthedocs.io is the project docs site; it is not in the official-docs-only allow-list, add a row.
Fetched 2026-12-14.

### A6.1 parse_schema
claim: `fastavro.parse_schema(schema)` returns a parsed schema; calling it is optional but speeds later operations.
url: https://fastavro.readthedocs.io/en/latest/schema.html
quote: "Returns a parsed avro schema"
quote: "It is not necessary to call parse_schema but doing so and saving the parsed schema for use later will make future operations faster"

### A6.2 schemaless_writer
claim: `schemaless_writer(fo, schema, record)` writes one record with no header.
url: https://fastavro.readthedocs.io/en/latest/writer.html
quote: "The schemaless_writer can only write a single record."
signature on page: `schemaless_writer(fo: IO, schema, record: Any, *, strict: bool = False, strict_allow_default: bool = False, disable_tuple_notation: bool = False)`

### A6.3 schemaless_reader with reader_schema
claim: `schemaless_reader(fo, writer_schema, reader_schema=None, ...)` takes the writer schema and an optional reader schema for migration.
url: https://fastavro.readthedocs.io/en/latest/reader.html
quote: "reader_schema – If the schema has changed since being written then the new schema can be given to allow for schema migration"
quote: "Reads a single record written using the schemaless_writer()"
note: the page does not use the words "schema resolution" for this function; "performs resolution" is inferred from "schema migration" plus the Avro spec (A5). Unverified until run.

### A6.4 exception on incompatible resolution
claim: UNSUPPORTED. No exception type is named for a failed resolution. Pages checked:
fastavro.readthedocs.io/en/latest/reader.html, writer.html, schema.html, validation.html, logical_types.html, index.html
(grep for error/exception/raise found only `strict` writer errors and the `validate(raise_errors)` flag).
Find the raised type by running a real incompatible read, and record it as measured, not documented.

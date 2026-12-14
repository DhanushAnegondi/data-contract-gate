# Source cards: buf (claim A7)

Run: 2026-12-14-M0.2a. Fetched 2026-12-14. Doc version: buf.build docs are unversioned (no version string on the pages).
Context only, not a docs card: GitHub API reports latest bufbuild/buf release tag v1.76.0 on 2026-12-14.
Domain note: buf.build/docs is the vendor docs site and is not in the official-docs-only allow-list; add a row.
Fetch method: curl of the public page, text extracted.

### A7.1 usage
claim: `buf breaking <input> --against <against-input>`; `--against` is required unless `--against-registry` is set; input defaults to ".".
url: https://buf.build/docs/reference/cli/buf/breaking/
version: unversioned docs
fetched: 2026-12-14
quote: "$ buf breaking <input> --against <against-input> [flags]"
quote: "Required, except if --against-registry is set."
example on https://buf.build/docs/breaking/ : "$ buf breaking --against '.git#branch=main'"

### A7.2 categories
claim: Four categories, strictest to most lenient: FILE (default), PACKAGE, WIRE_JSON, WIRE.
url: https://buf.build/docs/breaking/rules/#categories
version: unversioned docs
fetched: 2026-12-14
quote: "Buf’s breaking rules fit under four categories, from strictest to most lenient:"
quote: "WIRE_JSON: Detects changes that break wire (binary) or JSON encoding."
quote: "WIRE: Detects changes that break wire (binary) encoding."
quote: "FILE: Default."

### A7.3 buf.yaml v2 breaking.use
claim: In buf.yaml v2, `breaking: use:` lists categories or rules; FILE is used if unset.
url: https://buf.build/docs/configuration/v2/buf-yaml/
version: unversioned docs (config `version: v2`)
fetched: 2026-12-14
quote: "The FILE category is used if breaking is unset, which is conservative and appropriate for most teams."
example on page: `version: v2` / `breaking:` / `use:` / `- WIRE` / `- FILE_NO_DELETE`

### A7.4 deleted field without reserved
claim: Deleting a field without reserving it is caught by FIELD_NO_DELETE_UNLESS_NUMBER_RESERVED (categories WIRE, WIRE_JSON) and FIELD_NO_DELETE_UNLESS_NAME_RESERVED (category WIRE_JSON). FIELD_NO_DELETE (FILE, PACKAGE) fails any deletion.
url: https://buf.build/docs/breaking/rules/#field_no_delete_unless_number_reserved
version: unversioned docs
fetched: 2026-12-14
quote: "FIELD_NO_DELETE_UNLESS_NUMBER_RESERVED Categories: WIRE, WIRE_JSON This checks that message field is deleted without reserving the number."
quote: "FIELD_NO_DELETE_UNLESS_NAME_RESERVED Category: WIRE_JSON This checks that no message field is deleted without reserving the name."
quote: "FIELD_NO_DELETE Categories: FILE, PACKAGE This checks that no message field is deleted."
note: the number-rule sentence is copied verbatim and reads as a typo on the page (missing "no" / "unless"); the rule name carries the meaning. Under WIRE only the number rule applies.

### A7.5 install via npm
claim: The CLI installs as an npm package `@bufbuild/buf` and runs through npx.
url: https://buf.build/docs/cli/installation/
version: unversioned docs
fetched: 2026-12-14
quote: "Install the Buf CLI as a project-local dependency from npm: $ npm install @bufbuild/buf"
quote: "Invoke them through npx: $ npx buf --version"

# Source cards: Claude API (R6)
Fetched 2026-12-14. platform.claude.com/docs (docs.claude.com redirects there). Quotes byte-verified from page markdown (WebFetch returned markdown / curl `.md`).

### cl-1 model IDs
claim: Sonnet 5.5 is `claude-sonnet-5-5`; Haiku 5.5 is `claude-haiku-5-5` (dateless pinned snapshots). Opus 5.5 default effort medium, Sonnet 5.5 high, Haiku 5.5 medium.
url: https://platform.claude.com/docs/en/about-claude/models/overview
version: Latest models table, fetched 2026-12-14
fetched: 2026-12-14
quote: "| Claude API ID | `claude-fable-5-2` | `claude-opus-5-5` | `claude-sonnet-5-5` | `claude-haiku-5-5` |"
quote2: "Every Claude model ID is a pinned snapshot, including the dateless IDs used from the 4.6 generation on."

### cl-2 structured JSON output
claim: Structured output goes in `output_config.format` with type json_schema; in the Python SDK `client.messages.parse(..., output_format=PydanticModel)` validates and returns `parsed_output`. Models listed include claude-sonnet-5-5 and claude-haiku-5-5 (page metadata, WebFetch extract).
url: https://platform.claude.com/docs/en/build-with-claude/structured-outputs
version: current page
fetched: 2026-12-14
quote: "The request carries the schema in `output_config.format` with `type: "json_schema"`. SDK helpers set this for you."
quote2: "Pass a [Pydantic](https://docs.pydantic.dev/) model to `client.messages.parse()`, the recommended method, as `output_format`."
alt: "Strict tool use (`strict: true`): Guarantee schema validation on tool names and inputs."
caveat: Sonnet 5.5 and Opus 5.5 reject forced tool_choice (400); this is why structured outputs or strict tools with auto are the route. That caveat comes from the claude-api skill, not a fetched page: UNSUPPORTED from fetched docs.

### cl-3 headers and API key
claim: Direct HTTP needs Authorization Bearer (or legacy x-api-key), anthropic-version (example 2026-10-21) and content-type application/json; the SDK sends them.
url: https://platform.claude.com/docs/en/api/overview
version: current page
fetched: 2026-12-14
quote: "| `anthropic-version` | API version (for example, `2026-10-21`) | Yes |"
quote2: "If you use the [client SDK], it sends the authentication, version, and content-type headers for you."
quote3: "`x-api-key` | A Developer API key. Legacy fallback for `Authorization`."

### cl-4 ANTHROPIC_API_KEY
claim: The Python SDK reads ANTHROPIC_API_KEY from the environment automatically; if set it wins over CLI sign-in.
url: https://platform.claude.com/docs/en/get-api-key
version: current page
fetched: 2026-12-14
quote: "The SDK and the CLI read `ANTHROPIC_API_KEY` automatically."
quote2: "If `ANTHROPIC_API_KEY` is set, the SDK and the CLI use it and don't look for a CLI sign-in or Workload Identity Federation." (docs/en/manage-claude/authentication)

# Source cards: Wikimedia EventStreams recentchange (R3)
Fetched 2026-12-14. Wikitech page: oldid 2450267, last edited 2026-08-20 (action=raw checked). Schema: /mediawiki/recentchange/1.0.1 (draft-07).

### wm-1 URL, SSE
claim: The recentchange stream is https://stream.wikimedia.org/v2/stream/recentchange and speaks Server-Sent Events.
url: https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service
version: oldid 2450267 (2026-08-20)
fetched: 2026-12-14
quote: "Requesting <code>/v2/stream/recentchange</code> will start a stream of data in the SSE format."
note: Code samples use `const url = 'https://stream.wikimedia.org/v2/stream/recentchange';`.

### wm-2 resume
claim: Resume by timestamp with `since` (ISO-8601 or Date.parse-able) or by the Last-Event-ID header; SSE ids are timestamps, not offsets, in the multi-DC setup.
url: https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service
version: oldid 2450267
fetched: 2026-12-14
quote: "a <code>since</code> query parameter can be provided in the stream URL, e.g. <code>since=2018-06-14T00:00:00Z</code>."
quote2: "<code>id</code> fields will always use timestamps instead of offsets."

### wm-3 connection timeout
claim: The server drops connections after 15 minutes; clients must reconnect with Last-Event-ID.
url: https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service#Server-side_enforced_timeout
version: oldid 2450267
fetched: 2026-12-14
quote: "WMF's HTTP connection termination layer enforces a connection timeout of 15 minutes."

### wm-4 User-Agent
claim: Wikimedia API requests must send a meaningful User-Agent; EventStreams page points to this policy.
url: https://www.mediawiki.org/wiki/API:Etiquette
version: oldid 8373208 (2026-05-13)
fetched: 2026-12-14
quote: "API requests to Wikimedia wikis must include a meaningful User-Agent header."
note: WebFetch extract, not byte-verified. Format given: `User-Agent: clientname/version (contact information e.g. username, email) framework/version...`. Wikitech sample code uses `headers = {"User-Agent": ...}`.

### wm-5 schema fields and types
claim: recentchange schema 1.0.1 field types.
url: https://schema.wikimedia.org/repositories/primary/jsonschema/mediawiki/recentchange/latest.yaml
version: $id /mediawiki/recentchange/1.0.1
fetched: 2026-12-14
fields (all byte-verified from the YAML):
- `$schema` string, required, "A URI identifying the JSONSchema for this event" (example value `/mediawiki/recentchange/1.0.1`); `meta` required; additionalProperties true.
- meta.id string "Unique ID of this event"; meta.dt string date-time "UTC event datetime, in ISO-8601 format".
- type string: "One of "edit", "new", "log", "categorize", or "external"; or a number." (schema type is string, no enum constraint).
- namespace integer; "This is -1 ("Special") for log events."
- title string "Full page name, from Title::getPrefixedText."
- timestamp integer: "Unix timestamp (derived from rc_timestamp)."
- user string (rc_user_text); bot boolean (rc_bot); minor boolean (rc_minor).
- length.old / length.new integer or null; revision.old / revision.new integer or null.
- wiki string "wfWikiID ($wgDBprefix, $wgDBname)"; server_name string "$wgServerName".
caveat: revision.new is described "(rc_last_oldid)" and revision.old "(rc_this_oldid)" in the YAML (looks swapped); do not rely on the descriptions, verify on live events.
quote: "$id: /mediawiki/recentchange/1.0.1"

### wm-6 UNSUPPORTED: rate limits
UNSUPPORTED: pages checked: wikitech EventStreams_HTTP_Service (raw), mediawiki.org API:Etiquette. No stream-specific rate limit stated; only the 15-minute timeout (wm-3). API:Etiquette recommends serial requests and says edits are rate limited (WebFetch extract); no read-limit number for EventStreams.

### wm-7 UNSUPPORTED: licence of the event data
UNSUPPORTED: pages checked: wikitech EventStreams_HTTP_Service (raw; no licence text), stream.wikimedia.org/?doc (empty to the fetcher, JS page), schema YAML. The wiki footer CC BY-SA covers the wiki text, not stream data.

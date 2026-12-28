# wikimedia-streaming-pipeline
Real-time streaming pipeline: Wikimedia EventStreams → Kafka → Parquet, queried with DuckDB. Python, Docker, uv.

## Table of contents

- [Source: Wikimedia EventStreams](#source-wikimedia-eventstreams)
  - [Endpoint](#endpoint)
  - [Message format (SSE)](#message-format-sse)
  - [Key event fields](#key-event-fields)
  - [Volume and sizing](#volume-and-sizing)
  - [Open items](#open-items)
- [Resources](#resources)

## Source: Wikimedia EventStreams

### Endpoint

| | |
|---|---|
| URL | `https://stream.wikimedia.org/v2/stream/recentchange` |
| Protocol | Server-Sent Events (SSE) over HTTP; one long-lived connection |
| Auth | None. A descriptive `User-Agent` header is required by Wikimedia policy |

Quick check from a terminal:

```sh
curl -sN -H "User-Agent: <app>/<version> (<contact>)" \
  https://stream.wikimedia.org/v2/stream/recentchange | head -20
```

> **Debugging:** `curl: (56) Failure writing output` when piping into `head` is harmless: `head` closed the pipe.

### Message format (SSE)

Each message is a block of lines separated by a blank line:

| Line | Example | Meaning |
|---|---|---|
| `event:` | `message` | Event type. Always `message` for this stream. |
| `id:` | `[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":-1},{"topic":"codfw.mediawiki.recentchange","partition":0,"timestamp":1798492217723}]` | **Resume token.** JSON array with one position per Wikimedia datacenter (`eqiad`, `codfw`), given as a Kafka offset or a timestamp. Not a simple counter. |
| `data:` | `{"$schema":"/mediawiki/recentchange/1.0.0", ...}` | One event as a single line of JSON. |
| `:` | `:ok` | SSE comment / heartbeat. Ignore. |

### Key event fields

| Field | Type | Meaning | Notes |
|---|---|---|---|
| `meta.id` | UUID string | Unique ID of this event | Use as the deduplication key. |
| `id` | integer | Recent-change ID (`rcid`) | Unique only **within one wiki**, not across wikis. |
| `meta.request_id` | UUID string | ID of the request that caused the event | Shared by several events, e.g. one edit → several `categorize` events. |
| `timestamp` | Unix seconds | When the change happened in MediaWiki | Event time. |
| `meta.dt` | ISO-8601, ms | When the event entered Wikimedia's event pipeline | Observed 2–3 s after `timestamp`. Not interchangeable with it. |
| `type` | string | Kind of change | e.g. `edit`, `categorize`. |
| `wiki` / `server_name` | string | Source wiki | e.g. `enwiki` / `en.wikipedia.org`. |
| `bot` | boolean | Change made by a bot account | |
| `parsedcomment` | HTML string | Rendered edit summary | Large; a candidate to drop before storage. |

### Volume and sizing

Measured over 60 s on 2026-12-28, ~21:15 UTC (2,926 events):

| Metric | Value |
|---|---|
| Event rate | ~49 events/s |
| Average event size (`data:` JSON) | ~1.36 KB |
| Largest event in sample | ~4.4 KB |
| Data rate | ~66 KB/s |
| Per hour / day | ~238 MB / ~5.7 GB |
| Per week (Kafka default 7-day retention) | **~40 GB**, uncompressed |

Caveats: a single sample (Sunday evening, holiday week), so rates at peak times may be higher. Sizes are uncompressed JSON.

To reproduce:

```sh
curl -sN --max-time 60 -H "User-Agent: <app>/<version> (<contact>)" \
  https://stream.wikimedia.org/v2/stream/recentchange \
| LC_ALL=C awk '/^data: / { n++; b += length($0) - 6 }
    END { printf "events=%d bytes=%d avg=%.0f\n", n, b, b/n }'
```

### Open items

- [ ] Resume behaviour: reconnect with `Last-Event-ID` and with `?since=<ISO timestamp>`; find the history window limit.
- [ ] Second rate sample at a peak time.
- [ ] Choose the project's `User-Agent` string.

## Resources

- [API: Recent changes stream (MediaWiki)](https://www.mediawiki.org/wiki/API:Recent_changes_stream)
- [EventStreams HTTP Service (Wikitech)](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service)

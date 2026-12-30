# wikimedia-streaming-pipeline
Real-time streaming pipeline: Wikimedia EventStreams → Kafka → Parquet, queried with DuckDB. Python, Docker, uv.

## Table of contents

- [Architecture at a glance](#architecture-at-a-glance)
- [Source: Wikimedia EventStreams](#source-wikimedia-eventstreams)
  - [Endpoint](#endpoint)
  - [Message format (SSE)](#message-format-sse)
  - [Key event fields](#key-event-fields)
  - [Volume and sizing](#volume-and-sizing)
  - [Resume and history](#resume-and-history)
  - [Open items](#open-items)
- [Running Kafka locally](#running-kafka-locally)
  - [Prerequisites](#prerequisites)
  - [Start](#start)
  - [Create the topics (first run only)](#create-the-topics-first-run-only)
  - [Check from the host](#check-from-the-host)
  - [Stop and reset](#stop-and-reset)
- [Resources](#resources)

## Architecture at a glance

Where each component runs and how they connect. Click the image to open the full **4-page process definition diagram (PDF)**: architecture, the per-event process, failure modes and recovery, key design decisions, the data contract, production deltas, and open items.

[![Architecture of the streaming pipeline: Wikimedia EventStreams, producer, Kafka in Docker, consumer, Parquet and DuckDB](docs/diagrams/pipeline-architecture.png)](docs/diagrams/pipeline-pdd.pdf)

Planned components (milestone 4 onwards) are drawn dashed. The reasoning behind each decision is in [docs/DECISIONS.md](docs/DECISIONS.md), terms are explained in [docs/GLOSSARY.md](docs/GLOSSARY.md), and the diagram's editable source is [docs/diagrams/pipeline-pdd.html](docs/diagrams/pipeline-pdd.html).

## Source: Wikimedia EventStreams

### Endpoint

| | |
|---|---|
| URL | `https://stream.wikimedia.org/v2/stream/recentchange` |
| Protocol | Server-Sent Events (SSE) over HTTP; one long-lived connection |
| Auth | None. A descriptive `User-Agent` header is required by Wikimedia policy |
| This project's User-Agent | `wikistream-learning-bot/0.1 (https://github.com/agbulosk/wikimedia-streaming-pipeline)`. Follows the [User-Agent policy](https://foundation.wikimedia.org/wiki/Policy:Wikimedia_Foundation_User-Agent_Policy) format `<client>/<version> (<contact>)`, with "bot" as the policy recommends for automated clients. If you fork this, use your own. |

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

Measured over 60 s on Mon 2026-12-28, ~21:15 UTC (2,926 events):

| Metric | Value |
|---|---|
| Event rate | ~49 events/s |
| Average event size (`data:` JSON) | ~1.36 KB |
| Largest event in sample | ~4.4 KB |
| Data rate | ~66 KB/s |
| Per hour / day | ~238 MB / ~5.7 GB |
| Per week (Kafka default 7-day retention) | **~40 GB**, uncompressed |

Second sample, Tue 2026-12-29, ~16:00 UTC (European evening / US morning): 2,469 events, **~41 events/s**, ~1.31 KB/event (~32 GB/week).

Caveats: two one-minute samples, both in a holiday week. The rate was *lower* at the expected busier time, which suggests bot activity, not time of day, drives most of the variation. Treat the rate as **roughly 40–50 events/s, with bursts**. Sizes are uncompressed JSON.

To reproduce:

```sh
curl -sN --max-time 60 -H "User-Agent: <app>/<version> (<contact>)" \
  https://stream.wikimedia.org/v2/stream/recentchange \
| LC_ALL=C awk '/^data: / { n++; b += length($0) - 6 }
    END { printf "events=%d bytes=%d avg=%.0f\n", n, b, b/n }'
```

### Resume and history

Tested 2026-12-28 and 2026-12-29.

| Behaviour | Finding |
|---|---|
| Resume with `Last-Event-ID` | Sending a saved `id:` token back as the `Last-Event-ID` header resumes right after the last event seen. It still worked ~18 h later. |
| Without a token | The stream starts at the live end (now). Anything that happened while disconnected is skipped. |
| Resume with `?since=<ISO timestamp>` | Starts at the first event at or after that time. |
| History window | About **7 days** (`since=` 30 days back started at an event ~7 days 3 h old). The [docs](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service#Historical_Consumption) say "likely between 7 and 31 days", with no guarantee. |
| Asking for older than the window | **No error.** The stream silently starts at the oldest event it still has (measured, not documented). |
| Replay order | **Not in time order across datacenters.** A replay from 20:00 sent 781 `eqiad` events first, then `codfw` events. Each topic is in order on its own. |
| Token timestamp | The token's `timestamp` for an event is 1 ms after that event's `meta.dt`. |

Interactive explainer: **[Replay order explained](https://claude.ai/artifact/3vh3yRGUTSSjoT7Lq4sn4q)**. It simulates live versus replay, and shows why a replay isn't in event-time order across the two datacenters and what that does to an hourly file writer.

Example: resume from a saved token, or replay from a point in time:

```sh
curl -sN -H "User-Agent: <app>/<version> (<contact>)" -H "Last-Event-ID: <saved id: line>" \
  https://stream.wikimedia.org/v2/stream/recentchange
curl -sN -H "User-Agent: <app>/<version> (<contact>)" \
  "https://stream.wikimedia.org/v2/stream/recentchange?since=2026-12-28T20:00:00Z"
```

### Open items

- [x] Resume behaviour: reconnect with `Last-Event-ID` and with `?since=<ISO timestamp>`; find the history window limit. See [Resume and history](#resume-and-history).
- [x] Second rate sample at a peak time. See [Volume and sizing](#volume-and-sizing).
- [x] Choose the project's `User-Agent` string. See [Endpoint](#endpoint).
- [x] Why is the token's timestamp 1 ms after the event, and can two events with the same millisecond cause a duplicate or a gap on resume? The +1 ms stops the last event being resent, but could skip another event in the same topic and millisecond (a gap). Inferred, not confirmed. Plan: at-least-once delivery, deduplicated on `meta.id`.

## Running Kafka locally

Kafka runs in Docker as a single node in KRaft mode (broker and controller in one process), using `apache/kafka:4.4.0`. Its data lives on the named volume `kafka-data`. The setup and the reasoning behind it are in [docs/milestone-2-architecture.md](docs/milestone-2-architecture.md).

| Client runs… | Connect to |
|---|---|
| On your machine (producer, consumer, `kcat`) | `localhost:9092`, bound to `127.0.0.1` only |
| In a container on the compose network (e.g. the Kafka UI) | `kafka:19092` |
| Your browser, for the Kafka UI | http://localhost:8080, bound to `127.0.0.1` only |

This is a learning setup: one broker, replication factor 1, no authentication or encryption. Don't expose it beyond your machine.

### Prerequisites

- Docker Desktop, running. A disk limit (Settings → Resources) of ~64 GB leaves room for the `raw` topic's retention.
- Optional: [`kcat`](https://github.com/edenhill/kcat) to send and read messages from the host (`brew install kcat`).

### Start

From the repo root:

```sh
docker compose up -d                # start Kafka and the Kafka UI in the background
docker compose ps                   # kafka on 127.0.0.1:9092->9092/tcp, kafka-ui on 127.0.0.1:8080->8080/tcp
docker compose logs -f kafka        # wait for "Kafka Server started", then Ctrl+C (Kafka keeps running)
```

Lines starting with `[error][cds]` at the top of the log are a disabled Java startup optimisation, not a Kafka error.

Open http://localhost:8080 for the Kafka UI (`kafbat/kafka-ui`): topics, messages, and consumer groups with their lag.

### Create the topics (first run only)

Auto topic creation is **off** on the broker, so every topic must be created explicitly (the producer exits at startup if one is missing). Topics are stored on the volume, so this is needed once, and again after `docker compose down -v`:

```sh
# raw: every event, as received
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --topic raw \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=172800000 \
  --config retention.bytes=5368709120 \
  --config segment.bytes=268435456

# raw-dlq: malformed events the producer couldn't key (dead-letter topic)
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --topic raw-dlq \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --config retention.bytes=5368709120 \
  --config segment.bytes=268435456

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic raw
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic raw-dlq
```

| Setting | `raw` | `raw-dlq` | Why |
|---|---|---|---|
| Partitions | 3 | 3 | Up to 3 consumers in a group can share the work |
| Key (set by the producer) | `wiki:title` | none | Per-page ordering; bad events have no reliable key |
| `retention.ms` | 2 days | 7 days | `raw`: covers a weekend outage. `raw-dlq`: time to inspect, fix and backfill |
| `retention.bytes` | 5 GB per partition (15 GB total) | same | Safety cap for bursts or a flood of bad events |
| `segment.bytes` | 256 MB | 256 MB | Old data is deleted in smaller steps |

Full reasoning: [docs/DECISIONS.md](docs/DECISIONS.md) (topic design, retention, `raw-dlq`, auto topic creation).

### Check from the host

```sh
kcat -b localhost:9092 -L -t raw                         # metadata: broker at localhost:9092, 3 partitions
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
  --create --if-not-exists --topic test --partitions 1 --replication-factor 1   # scratch topic
echo "hello" | kcat -b localhost:9092 -t test -P         # send one message to the scratch topic
kcat -b localhost:9092 -t test -C -e                     # read it back, exit at the end
```

Use `test` only as a scratch topic, never `raw`, for test messages. Because auto topic creation is off, sending to a topic that doesn't exist fails instead of creating it.

### Stop and reset

| Command | Containers | Topics, messages and consumer offsets |
|---|---|---|
| `docker compose stop` | Stopped, kept | Kept |
| `docker compose start` | Started again | Kept |
| `docker compose down` | Removed | **Kept** (on the named volume) |
| `docker compose down -v` | Removed | **Deleted**, with no prompt. Re-create `raw` afterwards |

Housekeeping:

```sh
docker system df -v          # disk use per image and volume
docker volume prune          # remove unused anonymous volumes the image leaves behind; named volumes aren't touched (unless you add -a)
```

## Resources

- [API: Recent changes stream (MediaWiki)](https://www.mediawiki.org/wiki/API:Recent_changes_stream)
- [EventStreams HTTP Service (Wikitech)](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service)

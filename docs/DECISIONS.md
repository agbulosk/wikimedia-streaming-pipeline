# Design decisions

Every design and architecture decision in this project, with **why** it was made, what was rejected, and its limits. Newest milestone last. Terms are explained in [GLOSSARY.md](GLOSSARY.md). Numbered decisions (#1–#12) refer to the list in [PLAN.md](PLAN.md#open-design-decisions).

**Last updated:** 2026-12-30 (milestone 3)

**Status values:** **Decided** = settled. **Leaning** = a starting position from homework, to test in a later milestone. **Open** = not settled yet.

## Table of contents

- [Summary](#summary)
- [Architecture: Kafka, run in Docker](#architecture-kafka-run-in-docker)
- [Milestone 1: the source](#milestone-1-the-source)
- [Milestone 2: Kafka infrastructure](#milestone-2-kafka-infrastructure)
- [Milestone 3: producer](#milestone-3-producer)
- [Still open](#still-open)

## Summary

| Decision | Choice | Status | Milestone |
|---|---|---|---|
| [Architecture: Kafka, run in Docker](#architecture-kafka-run-in-docker) | Kafka as the buffer between producer and consumer; Kafka runs in Docker, the Python programs on the host | Decided | Plan |
| [Delivery semantics (#7)](#delivery-semantics-7) | At-least-once, dedup on `meta.id` | Decided | M1 |
| [Event time for partitioning (#4)](#event-time-and-disk-partitioning-4) | `timestamp`, by UTC date | Leaning | M1 |
| [Filtering (#2)](#filtering-2) | Send everything raw; filter in the consumer | Leaning | M1 |
| [User-Agent](#user-agent) | `wikistream-learning-bot/0.1 (<repo URL>)` + library part | Decided | M1 |
| [Kafka image](#kafka-image) | `apache/kafka:4.4.0`, KRaft single node | Decided | M2 |
| [Topic design and key (#1)](#topic-design-and-message-key-1) | `raw`: 3 partitions, key `wiki:title`, RF 1 | Decided | M2 |
| [Retention (#10)](#retention-10) | 2 days / 5 GB per partition / 256 MB segments | Decided | M2 |
| [Networking](#networking-listeners-and-port-binding) | 3 listeners; port bound to `127.0.0.1` | Decided | M2 |
| [Storage](#storage-named-volume) | Named volume at `/var/lib/kafka/data` | Decided | M2 |
| [Kafka UI](#kafka-ui) | `kafbat/kafka-ui:v1.5.1` | Decided | M2 |
| [Docker as a dependency](#docker-is-a-system-prerequisite) | System prerequisite in the README, not a uv dependency | Decided | M3 |
| [Source client (#11)](#source-client-11) | `requests-sse` | Decided | M3 |
| [Kafka client library](#kafka-client-library) | `confluent-kafka` | Decided | M3 |
| [Message format](#message-format) | Raw value, key `wiki:title` (null if no title), token header, bad events → `raw-dlq` | Decided | M3 |
| [`raw-dlq` topic](#raw-dlq-topic) | 3 partitions, 7 days / 5 GB per partition / 256 MB segments | Decided | M3 |
| [Producer reliability settings (#7)](#producer-reliability-settings-7) | Idempotence on, `acks=all`, `zstd`, `linger.ms` 200, 5 min timeout; stop on final failure | Decided | M3 |
| [Resume token](#resume-token) | Atomic local file; `flush()` checkpoint every 5 s + on shutdown; live end if none; −1 ms on resume | Decided | M3 |
| [Auto topic creation](#auto-topic-creation) | Off on the broker; producer checks topics exist at startup | Decided | M3 |

## Architecture: Kafka, run in Docker

Set in [PLAN.md](PLAN.md) before milestone 1; reasoning written down 2026-12-30.

- **Decision:** a Kafka topic sits between the producer (reads Wikimedia) and the consumer (writes Parquet). Kafka runs in Docker; the producer and consumer run on the host with `uv run`.
- **Why Kafka:**
  - At ~50 events/s, one script writing Parquet directly would work. Kafka is here because the goal is learning streaming, and it solves the core streaming problems:
  - **Decoupling:** reading and writing can each fail, restart or run at their own speed. Without Kafka, a slow or crashed writer stops reading, and Wikimedia's ~7-day history is the only buffer.
  - **Replay:** after a bug, re-read `raw` from an older offset instead of re-fetching from Wikimedia.
  - **Several readers:** another consumer group (alerts, dashboards) can read the same data independently.
  - **Separate positions:** the producer tracks its resume token, the consumer its offsets.
  - The industry standard: its concepts carry over to Redpanda, Kinesis and Pub/Sub.
- **Why Docker:** runs Kafka without installing Java on the Mac; the pinned image is the same for anyone who clones the repo (milestone 6); `down -v` resets it in seconds; production also runs Kafka in containers. The Python programs stay on the host so they're easy to debug.
- **Rejected:**
  - No broker, one script: simplest, but nothing to learn about decoupling or replay, and fragile.
  - A queue (RabbitMQ, SQS): deletes messages once read, so no replay.
  - Kinesis, Pub/Sub, managed Kafka: cost money and need the internet and credentials.
  - `brew install kafka`: a Java install to manage, harder to reset.
- **Limit:** more moving parts than this data volume needs. That's the price of learning the patterns.

## Milestone 1: the source

Details: [milestone-1-progress.md](milestone-1-progress.md).

### Delivery semantics (#7)

- **Decision:** at-least-once delivery, with duplicates removed downstream by `meta.id`.
- **Why:**
  - A gap (lost event) is silent and can't be fixed later. A duplicate can be fixed by deduping on `meta.id`.
  - Wikimedia's resume token is the last event's time + 1 ms, so resuming can skip another event from the same millisecond. Dedup is needed anyway, because a crash between receiving an event and saving the token replays events.
  - So: save positions **after** the write is confirmed (Kafka ack in M3, Parquet write in M4), and accept replays.
- **Rejected:** at-most-once (silent loss). Exactly-once end to end: hard to get, and at-least-once plus dedup gives the same result for this data.

### Event time and disk partitioning (#4)

- **Leaning:** partition Parquet by the UTC date of `timestamp` (event time).
- **Why:** `timestamp` is when the change happened; `meta.dt` is when it entered Wikimedia's pipeline. Daily partitions are never "closed", so late or replayed events go in as new files in the right older date. Hourly partitions would hit late data far more often.
- **To settle in:** milestone 4.

### Filtering (#2)

- **Leaning:** the producer sends events **raw**; the consumer picks the columns for Parquet.
- **Why:** anything the producer drops is gone for good once Wikimedia's ~7-day history moves past it. Filtering downstream costs disk but lets you change your mind and reprocess from Kafka.
- **To settle in:** milestone 3 (checklist).

### User-Agent

- **Decision:** `wikistream-learning-bot/0.1 (https://github.com/agbulosk/wikimedia-streaming-pipeline)`, plus the library part (`requests-sse/<version>`) from M3.
- **Why:** Wikimedia's User-Agent policy requires `<client>/<version> (<contact>)`; a website contact is allowed; "bot" in the name is the recommended convention.

## Milestone 2: Kafka infrastructure

Details: [milestone-2-progress.md](milestone-2-progress.md), diagrams in [milestone-2-architecture.md](milestone-2-architecture.md).

### Kafka image

- **Decision:** `apache/kafka:4.4.0`, one node in KRaft mode (broker and controller combined).
- **Why:** the official Apache image runs standard JVM Kafka, so what you learn transfers anywhere, and its settings match the Apache docs. It runs single-node KRaft by default. Pinned to the newest stable release (not `latest`) so it can't change underneath you, and built for `arm64`.
- **Rejected:** `apache/kafka-native` (experimental, no JVM tools); `confluentinc/cp-kafka` (different versioning and env-var style, extras not needed); `bitnami/kafka` (free images no longer updated).
- **Limit:** a controller group of 1 can't survive a failure. Fine on a laptop; production runs 3 dedicated controllers.

### Topic design and message key (#1)

- **Decision:** topic `raw`, **3 partitions**, key **`wiki:title`** (e.g. `itwiki:Otto von Bismarck`), replication factor 1.
- **Why the key:**
  - **Kafka only orders messages within a partition, and the key picks the partition.** The same key always lands in the same partition, in send order.
  - **`title`** keeps all changes to one page in order, so the `revision.old → revision.new` chain is easy to follow downstream (e.g. a page's latest state).
  - **`wiki`** is needed because titles aren't unique across wikis: "Python" exists on `enwiki`, `dewiki`, `frwiki`… Together they name exactly one page.
  - Millions of distinct pages make it spread **evenly** across partitions.
- **Rejected keys:**
  - No key: no ordering at all, nothing to learn.
  - `meta.id`: unique per event, so it orders nothing, and Kafka doesn't dedupe by key.
  - `wiki` alone: skewed. A few wikis (`commonswiki`, `wikidatawiki`) would overload one partition.
- **Why 3 partitions:** throughput doesn't decide it (~45 events/s, bursts ~300/s; one partition handles thousands). 3 lets up to 3 consumers in a group share the work, so milestones 4–5 can show consumer groups and rebalancing. Partitions can be added but never removed, and adding them remaps keys, so choose now.
- **Why replication factor 1:** there's only one broker. Kafka is a buffer here, not the system of record, and recent events can be re-fetched from Wikimedia's ~7 days.
- **Limits:** order is "as received". The source isn't ordered across datacenters, so it isn't guaranteed to be the true edit order. Dedup on `meta.id` stays the consumer's job. Losing the volume loses everything in Kafka.

### Retention (#10)

- **Decision:** topic-level settings on `raw`: `retention.ms` = 2 days, `retention.bytes` = 5 GB **per partition** (15 GB total), `segment.bytes` = 256 MB.
- **Why:**
  - ~45 events/s × ~1.3 KB ≈ 5 GB/day uncompressed, so 2 days ≈ 10 GB (less with producer compression).
  - 2 days covers a weekend with the Mac off or the consumer broken. Longer outages can be backfilled from Wikimedia with `since=`.
  - `retention.bytes` is a safety cap for bursts.
  - Kafka deletes whole segments only; 256 MB (instead of the 1 GB default) keeps disk use close to the settings.
  - Set per topic so they only apply to `raw` and show in `--describe`.
- **Limit:** a consumer down for more than 2 days loses data from Kafka; it must be backfilled from Wikimedia within its ~7 days.

### Networking: listeners and port binding

- **Decision:** three listeners: `CONTROLLER` (9093, Kafka's own traffic), `INTERNAL` (`kafka:19092`, for containers like the UI), `EXTERNAL` (`localhost:9092`, for programs on the Mac). The published port is bound to `127.0.0.1`.
- **Why:** after bootstrap, a client connects to the address Kafka *advertises*, which must work from where the client is. `kafka` only resolves inside the compose network; `localhost` only means the Mac from the Mac. Binding to `127.0.0.1` stops other devices on the network reaching an unauthenticated Kafka.

### Storage: named volume

- **Decision:** Kafka's data on the named volume `kafka-data`, mounted at `/var/lib/kafka/data` (`KAFKA_LOG_DIRS`).
- **Why:** topics, messages and committed offsets survive `docker compose down` → `up` (test C). The image's default `/tmp/kraft-combined-logs` doesn't work with a fresh volume for its non-root user.
- **Limit:** `down -v` deletes everything without asking.

### Kafka UI

- **Decision:** `kafbat/kafka-ui:v1.5.1` at http://localhost:8080, bound to `127.0.0.1`, connected through `INTERNAL`.
- **Why:** browse topics and messages while learning (milestone 3's goal is "verified in the UI"). The maintained continuation of provectus kafka-ui; newest stable, `arm64`.

## Milestone 3: producer

Details: [milestone-3-progress.md](milestone-3-progress.md).

### Docker is a system prerequisite

- **Decision:** Docker stays a prerequisite in the README; it is not a uv dependency.
- **Why:** uv only manages Python packages. The `docker` PyPI package is the SDK for controlling containers from Python, which nothing here does: the producer and consumer only talk to Kafka on `localhost:9092`. The image version is already pinned in `docker-compose.yml`.

### Source client (#11)

- **Decision (2026-12-30):** `requests-sse` 0.5.3, instead of Pywikibot.
- **Why:**
  - There are two recovery problems. An **in-process reconnect** is handled by both libraries. A **restart after a crash** is handled by neither: the producer must save the token itself, after Kafka acknowledges the event.
  - That second problem is the skill that transfers (Kafka offsets, CDC log positions, Kinesis sequence numbers). It needs the SSE `id:` on every message, which `requests-sse` gives directly.
  - Pywikibot's `EventStreams` iterator appears to give only the parsed JSON, without the `id:` (not checked: `pywikibot/comms/eventstreams.py`). It also needs site and family config unrelated to streaming.
- **Rejected:** Pywikibot (above); raw `requests` with a hand-written SSE parser (plumbing, not streaming).
- **Plan:** start with `requests-sse`'s automatic retries off or limited, so disconnects are visible and handled in our own code.

### Kafka client library

- **Decision (2026-12-30):** `confluent-kafka` 2.16.2.
- **Why:**
  - The most common Python Kafka client in production; higher-level Python stream libraries build on it.
  - It wraps librdkafka, which also powers `kcat` and the Go/.NET/Node clients, and uses the standard Kafka config names (`acks`, `linger.ms`, `enable.idempotence`). What you learn transfers.
  - Mature idempotent producer and Kafka 4.x support.
  - The code you write with it is plain Python; only its internals are C.
- **Rejected:** `kafka-python`: readable all the way down in Python, but a smaller user base, gaps in maintenance, and idempotence and Kafka 4.x support to check per version. Speed didn't decide it: both handle ~50 events/s easily.
- **Trade-offs to remember:**
  - Delivery callbacks only run when you call `poll()` or `flush()`. Forget it and the resume token never advances.
  - Config keys are plain strings: a typo fails at runtime, not in `ty`, and unit tests won't catch it (tests G–J will).
  - You can't step into its internals in a debugger.

### Message format

- **Decision (2026-12-30):**
  - **Which SSE events:** only `type == "message"` events. `requests-sse` drops heartbeat comments before your loop sees them.
  - **Key:** `wiki:title`, UTF-8. No `title` → **null key** and a `WARNING`.
  - **Value:** the `data:` text **as received**, not re-serialized. Parsed only to build the key.
  - **Headers:** the resume token (SSE `id:`).
  - **Malformed events** (invalid JSON or no `wiki`): the producer keeps going and sends the original to dead-letter topic **`raw-dlq`**, with error and token headers. A `WARNING` per event, a periodic count, and a summary on graceful shutdown.
- **Why:**
  - `raw` is the landing zone: unchanged source text means a later bug is fixed by reprocessing from Kafka. A re-serializing producer could corrupt stored data for good.
  - A page-less event has no page to keep in order, so a null key loses nothing.
  - The token header lets the newest message carry the restart position (an option for the resume token decision).
  - Bad events must be **stored as they happen**, not collected for the end: a streaming producer has no end, and a crash loses memory. With the originals in `raw-dlq`, backfilling is replaying them through the fixed code, independent of Wikimedia's ~7-day history. (Batch equivalent: a rejects table, reprocessed after the fix.)
- **Rejected:**
  - Value: re-serialized JSON; an envelope wrapping the event (consumers must unwrap).
  - No title: a fallback key `wiki:` (more logic, no real gain); dropping it.
  - Bad events: crash (poison pill loop); log and skip (silent loss); `raw` with an error header (every consumer must filter); a local file (not replayable with Kafka tools, partial lines on crash).
  - Headers not added yet: arrival time, producer version. They can be added later without breaking consumers.
- **Limits and follow-ups:** `raw-dlq` is configured in the [next decision](#raw-dlq-topic). A bad event counts as handled once its DLQ write is acked, so the token may move past it. `requests-sse` 0.5.3 reconnects forever with doubling waits and hides heartbeats (check in test J and the reliability settings).

### `raw-dlq` topic

- **Decision (2026-12-30):** 3 partitions, replication factor 1, null keys; `retention.ms` 7 days, `retention.bytes` 5 GB **per partition** (15 GB max), `segment.bytes` 256 MB.
- **Why:** configured the same way as `raw` (same partitions, size cap and segments); 7 days matches Wikimedia's history window; the size cap protects the disk if a bug or schema change floods the DLQ with every event (~5 GB/day).
- **Rejected:** 1 partition (would also have fit: tiny volume, no ordering needed); 14 or 30 days (more time to fix); a 1–2 GB cap (smaller footprint, but a flood fills it in hours).
- **Limits:**
  - No guaranteed margin past Wikimedia's ~7 days: a bad event noticed after a week may be gone from both. A nearly empty topic's active segment only rolls after `segment.ms` (default 7 days), so events usually last 7–14 days, but that isn't guaranteed.
  - Worst case with both topics flooded ≈ 31.5 GB of Kafka disk, under the 64 GB Docker Desktop limit.

### Producer reliability settings (#7)

- **Decision (2026-12-30):** `enable.idempotence=true` (forces `acks=all`), `compression.type=zstd`, `linger.ms=200`, `delivery.timeout.ms=300000` (default), default retries and buffer limits. When a message finally fails: log it, don't move the token, flush with a time limit, exit non-zero, and replay from the token on restart.
- **Why:**
  - Idempotence stops duplicates from the producer's own retries and keeps per-partition order. librdkafka defaults it to off; Java and production use it on.
  - `acks=all` costs nothing extra with one broker, and is the habit a real cluster needs.
  - `zstd` gives the best ratio for JSON; CPU doesn't matter at ~50 events/s.
  - Compression works per batch: the 5 ms default `linger.ms` gives ~1 message per batch at this rate, so 200 ms is what makes compression useful. The 0.2 s of latency doesn't matter before batched Parquet writes.
  - The 5 min timeout means a shorter Kafka outage only fills the buffer (~15,000 messages, ~20 MB) and loses nothing.
  - Stopping on a final failure is loud and loses nothing: the token still covers every unconfirmed event.
- **Rejected:** idempotence off; `acks=1`; `lz4` or no compression; 5 ms or 500 ms linger; retrying failed messages forever (memory grows, per-key order can break); log and skip (silent loss).
- **Limits and follow-ups:** a Kafka outage over 5 min stops the producer, and someone has to restart it. `BufferError` (buffer full) is backpressure: `poll()` and retry. Measure the real compression ratio in test G.

### Resume token

- **Decision (2026-12-30):**
  - Store it in `state/producer_token.json` (git-ignored), written atomically (temp file → fsync → rename). The message header keeps a copy for auditing.
  - Checkpoint every **5 s** and on graceful shutdown: `flush()`, then save the token of the last event read before the flush, only if every delivery since the last checkpoint succeeded.
  - One producer instance writes to `raw` and `raw-dlq`, so one `flush()` covers both.
  - No token → start at the live end with a `WARNING`.
  - On resume, subtract 1 ms from each `timestamp` entry of the token.
- **Why:**
  - Acks come back out of order across partitions, so the newest message header can be ahead of an event that never landed. A file only ever holds a token whose events are all acked.
  - After `flush()` nothing waits in memory, so the periodic checkpoint handles out-of-order acks for both topics with very little code.
  - 5 s bounds a crash replay to ~250 events (removed by dedup), at a cost of a ~200 ms pause per checkpoint.
  - The −1 ms turns milestone 1's rare same-millisecond skip into a rare duplicate, consistent with at-least-once.
  - The atomic write means a crash never leaves half a file.
- **Rejected:** reading the token back from headers (needs the oldest of each partition's latest token across two topics: complex and easy to get wrong); a compacted state topic like Kafka Connect uses (a third topic, more code, wiped with the volume); 30 s checkpoints (bigger replays); tracking the contiguous acked prefix (more code and edge cases); requiring `--since` or a fixed look-back when there's no token; using the token as is.
- **Limits:**
  - In-process reconnects inside `requests-sse` re-send its own, unadjusted token, so the same-millisecond skip remains possible there until reconnects are handled in our own code.
  - Losing the file means starting at the live end: the gap shows in the logs and can be backfilled with `since=` within ~7 days.

### Auto topic creation

- **Decision (2026-12-30):** `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` on the broker; topics are created only with `kafka-topics.sh`. The producer checks that `raw` and `raw-dlq` exist (`list_topics`) before connecting to Wikimedia, and exits non-zero naming any missing topic.
- **Why:** with the default (`true`), a misspelled topic name silently creates a new topic with broker defaults (1 partition, 7 days, 1 GB segments), and events go where nobody reads them. Turning it off on the broker protects every client. The startup check turns a ~30 s delivery-error wait into an immediate, clear failure before any events are read.
- **Rejected:** off in the producer only (`allow.auto.create.topics`: protects one program, other clients can still create topics); leaving it on; no startup check.
- **Limits:** every topic must be created by hand, including after `docker compose down -v`.

## Still open

Milestone 3 design is settled. Next: implement the producer.

Later milestones: #3 flush policy, #5 offset commits, #6 duplicates, #8 graceful shutdown, #9 bad data, #12 querying.

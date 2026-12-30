# Milestone 3 — Producer: progress notes

**Goal (from [PLAN.md](PLAN.md)):** EventStreams events, read with `requests-sse`, land in the Kafka topic (verified in the UI).

**Status:** in progress (started 2026-12-29).

**Last updated:** 2026-12-30

## Table of contents

- [Inputs from milestones 1 and 2](#inputs-from-milestones-1-and-2)
- [Concepts to learn](#concepts-to-learn)
- [Design decisions to settle](#design-decisions-to-settle)
- [Tests](#tests)
- [Checklist](#checklist)
- [Homework questions](#homework-questions)

## Inputs from milestones 1 and 2

From [milestone-1-progress.md](milestone-1-progress.md) (the source):

- Stream: `https://stream.wikimedia.org/v2/stream/recentchange`, ~40–50 events/s, ~1.3 KB/event, bursts from bot activity.
- Each SSE message's `id:` line is the resume token: one entry per datacenter topic, sent back as `Last-Event-ID`. History is ~7 days; asking for more gives no error.
- The token is the last event's time + 1 ms, so prefer at-least-once and dedupe on `meta.id` downstream. Replays aren't in time order across the two datacenters.
- User-Agent: `wikistream-learning-bot/0.1 (https://github.com/agbulosk/wikimedia-streaming-pipeline)`. Add the library part (`requests-sse/<version>`) in this milestone.
- Recorded fixture for unit tests: `tests/resources/recentchange_sample.sse` (50 raw events).
- Homework answer 11: save the token **after** Kafka acknowledges the event.

From [milestone-2-progress.md](milestone-2-progress.md) (Kafka):

- Connect from the Mac at `localhost:9092`. Kafka UI at http://localhost:8080.
- Topic `raw`: 3 partitions, key `wiki:title`, 2-day / 5 GB-per-partition retention, 256 MB segments.
- Auto topic creation is on by default: a misspelled topic name silently creates a new topic with broker defaults.

## Concepts to learn

| Concept | Why it matters here |
|---|---|
| Producer client and serialization | Kafka stores bytes: the producer turns the key and the event JSON into bytes |
| `acks` (0, 1, all) | When the producer counts a message as safely written |
| Idempotent producer | Stops Kafka-side duplicates when the producer retries a send |
| Batching (`linger.ms`, `batch.size`) and `compression.type` | Throughput vs latency, and disk use (decision #10) |
| Asynchronous send, delivery callbacks, `flush()` | A send isn't done when the call returns; you learn the result later |
| Backpressure: the producer's buffer filling up | What happens when Kafka is slow or down but Wikimedia keeps sending |
| Resume token persistence | Restarting without gaps (milestone 1) |
| Graceful shutdown | Ctrl+C must not lose events still in the buffer (decision #8) |
| SSE client (`requests-sse`) | Reading the `id:` on each message; its in-process reconnect (`Last-Event-ID`) vs a restart after a crash, which only your saved token covers |

## Design decisions to settle

Write the decision and the reasoning before writing the code for it.

**#11 Source client:** Pywikibot or `requests-sse`? *(Decided 2026-12-30.)*

- My decision: `requests-sse`, in place of Pywikibot.
- Reasoning:
  - There are two recovery problems. An **in-process reconnect** (the connection drops, the process keeps running) is handled by both libraries. A **restart after a crash** (the last `id:` was only in memory) is handled by neither: the producer must save the token itself, after Kafka acknowledges the event.
  - That second problem is the skill that transfers (Kafka offsets, CDC log positions, Kinesis sequence numbers). It needs the SSE `id:` on every message, and `requests-sse` gives it directly.
  - Pywikibot's `EventStreams` iterator appears to give only each event's parsed JSON, without the `id:`. That would leave a coarser `since=<timestamp>` resume (not checked yet: see `pywikibot/comms/eventstreams.py`).
  - Pywikibot also brings site and family config that has nothing to do with streaming.
  - Not raw `requests` either: parsing SSE lines is plumbing, not streaming.
  - Start with `requests-sse`'s automatic retries off or limited, so a disconnect is visible and handled in our own code.

**Kafka client library:** which Python Kafka client? (A runtime dependency: confirm before adding.)

- My decision:
- Reasoning:

**#2 Filtering:** filter in the producer, or send everything raw? (Milestone 1 homework answer 7 leaned to raw.)

- My decision:
- Reasoning:

**Message format:** what goes in the key, value and headers? What about events without a `title`? *(Decided 2026-12-30.)*

- My decision:
  - **Which SSE events:** only `MessageEvent`s from `requests-sse` with `type == "message"`. Heartbeats (`:ok`) never reach the loop: the library drops comment lines.
  - **Key:** `wiki:title`, UTF-8. **No `title`:** no key (null; Kafka picks the partition), plus a `WARNING` log.
  - **Value:** the `data:` text **as received** (`event.data` encoded to UTF-8), not re-serialized. The producer parses it only to build the key.
  - **Headers:** the resume token (the message's SSE `id:`, from `event.last_event_id`).
  - **Malformed events** (invalid JSON, or no `wiki`, so no key can be built): **never stop the producer.** Send the original data to a dead-letter topic **`raw-dlq`**, with headers for the error and the resume token. Log a short `WARNING` per bad event, a count every few minutes, and a summary on graceful shutdown.
- Reasoning:
  - **Raw value:** `raw` is the landing zone. Keeping the source text unchanged means a later bug can be fixed by reprocessing from Kafka; a re-serializing producer bug would change stored data for good.
  - **Null key for no `title`:** a page-less event has no page to keep in order, so nothing is gained by a fallback key, and nothing is lost by sending it.
  - **Token header:** the newest message then carries the restart position, which keeps "store the token in Kafka" open for the resume token decision.
  - **Not chosen as headers yet:** arrival time and producer version. Can be added later without breaking consumers.
  - **Dead-letter topic instead of "collect and log at the end":** a streaming producer has no end, and a crash would lose an in-memory list. Storing each bad event as it happens keeps it for inspection, and backfilling means replaying `raw-dlq` through the fixed code, without depending on Wikimedia's ~7-day history.
  - **Rejected for bad events:** crash (a "poison pill": the token replays the same event and it crashes again); log and skip (a silent loss); `raw` with an error header (every consumer would have to filter); a local file (outside Kafka, can't be replayed with Kafka tools, and a crash can leave a partial line).
  - **Follow-ups:**
    - A bad event counts as handled once its `raw-dlq` write is acked, so the resume token may move past it (resume token decision).
    - Create `raw-dlq` (partitions and retention: see the `raw-dlq` topic decision below).
    - `requests-sse` reconnects forever with doubling waits and hides heartbeats. Look at this in test J and in the reliability settings.

**`raw-dlq` topic:** how many partitions, and what retention? *(Decided 2026-12-30.)*

- My decision: **3 partitions**, replication factor 1, null keys. Topic-level settings:

  | Setting | Value |
  |---|---|
  | `retention.ms` | `604800000` (7 days) |
  | `retention.bytes` | `5368709120` (5 GB **per partition** → 15 GB max for 3 partitions) |
  | `segment.bytes` | `268435456` (256 MB) |

- Reasoning:
  - Same partitions, size cap and segment size as `raw`, so the two topics are configured the same way.
  - 7 days matches Wikimedia's history window.
  - The size cap is the safety net if a bug or schema change sends every event (~5 GB/day) to the DLQ.
- Limits:
  - No margin past Wikimedia's ~7 days. A bad event noticed after a week may be gone from both. In practice it usually lasts longer, because a nearly empty topic's active segment only rolls after `segment.ms` (default 7 days), but that isn't guaranteed.
  - Worst-case Kafka disk with both topics flooded ≈ 31.5 GB, under the 64 GB Docker Desktop limit.

**Producer reliability settings:** `acks`, idempotence, retries, compression. *(Part of decision #7.)* *(Decided 2026-12-30.)*

- My decision (`confluent-kafka` / librdkafka config names):

  | Setting | Value | librdkafka default |
  |---|---|---|
  | `enable.idempotence` | `true` | `false` |
  | `acks` | `all` (forced by idempotence) | `all` |
  | `compression.type` | `zstd` | `none` |
  | `linger.ms` | `200` | `5` |
  | `delivery.timeout.ms` | `300000` (5 min, kept) | `300000` |
  | Retries, buffer limits | defaults (retries bounded by the timeout; 100,000 messages / 1 GB) | |

  - **When a message finally fails** (delivery callback error): log it, don't move the token past it, flush what's left with a time limit, and exit non-zero. On restart, the producer replays from the last safe token.
- Reasoning:
  - **Idempotence:** stops duplicates from the producer's own retries and keeps per-partition order when it retries. It's Java's default and standard in production. With one broker, `acks=all` costs nothing extra (`min.insync.replicas=1`), and it's the right habit for a real cluster.
  - **zstd:** best ratio for JSON. CPU doesn't matter at ~50 events/s. This is what decision #10 counted on to shrink `raw`.
  - **`linger.ms` 200:** compression works per batch. At ~50 events/s over 3 partitions, the 5 ms default gives ~1 message per batch, which barely compresses. 200 ms gives a few per partition, more in bursts. 0.2 s of added latency doesn't matter before batched Parquet writes.
  - **5 min timeout:** a Kafka outage shorter than that only fills the buffer (~15,000 messages, ~20 MB) and loses nothing.
  - **Stop on failure:** loud and safe. The token covers every unconfirmed event, so stopping and replaying is at-least-once working as intended.
  - **Rejected:** idempotence off (retries can duplicate); `acks=1` (the same on one broker, but loses data on a cluster); `lz4` (faster, worse ratio; not needed); no compression; 5 ms or 500 ms linger; retrying failed messages forever (memory grows, per-key order can break); log and skip (silent loss).
- Follow-ups:
  - **Test J now has an expected result:** a Kafka outage under 5 minutes loses nothing. A longer outage makes the producer exit non-zero, and a restart replays from the token.
  - **`BufferError`** (buffer full) is backpressure, not a failure: call `poll()` to let deliveries finish, then retry the `produce()`.
  - **Measure the compression ratio** in test G (topic size in the UI vs ~1.3 KB/event).

**Resume token:** where is it stored, when is it saved relative to Kafka's ack, and how often? *(Decided 2026-12-30.)*

- My decision:
  - **Where:** a local file, `state/producer_token.json` (git-ignored), written atomically: write a temp file, fsync it, then rename it over the old one. Messages keep the token header too, for auditing.
  - **When and how often:** a **periodic `flush()` checkpoint every 5 seconds**, plus once on graceful shutdown. Remember the token of the last event read, call `flush()`, and save that token only if every delivery since the last checkpoint succeeded.
  - **One producer instance** writes to both `raw` and `raw-dlq`, so a single `flush()` covers both topics.
  - **No saved token** (first run, or the file was deleted): start at the live end and log a `WARNING`. Backfill older data with `since=` if needed.
  - **+1 ms fix:** before sending a saved token as `Last-Event-ID`, subtract 1 ms from each `timestamp` entry. `offset` entries are left as they are.
- Reasoning:
  - **File, not headers:** acks arrive out of order across partitions, so the newest header can be ahead of an event that never landed. Resuming from it would skip that event. Reading back safely means taking the oldest of each partition's latest token across two topics, which is a lot of logic to get wrong. A file is simple, easy to inspect, and only ever holds a token whose events are all acked.
  - **Atomic write:** a crash mid-write leaves either the old file or the new one, never half a file.
  - **Periodic flush:** after `flush()`, nothing is waiting in memory, so out-of-order acks can't cause a skip. 5 s means a crash replays at most ~250 events (removed by dedup on `meta.id`). Each flush pauses reading for about one `linger.ms` window (~200 ms), which is fine at this rate.
  - **Live end when there's no token:** right for a first run. A lost file shows in the logs instead of silently replaying or skipping.
  - **−1 ms:** turns milestone 1's rare silent skip (another event in the same millisecond) into a rare duplicate, which fits at-least-once.
  - **Rejected:**
    - Reading the token back from headers (complex and easy to get wrong).
    - A compacted state topic (a third topic, more code, and it's wiped with the Kafka volume).
    - Checkpointing every 30 s (bigger replays).
    - Tracking the contiguous acked prefix (more code and edge cases).
    - Requiring `--since` when there's no token, or a fixed look-back (hides a lost file).
    - Using the token as is.
- Follow-ups:
  - Add `state/` to `.gitignore`.
  - Pass the adjusted token to `requests-sse`'s `EventSource(latest_event_id=…)`.
  - **Gap:** on an *in-process* reconnect, `requests-sse` re-sends its own, unadjusted token, so the same-millisecond skip can still happen there. Handling reconnects ourselves (library retries off) closes it: see the reconnect plan under #11.
  - If a delivery fails between checkpoints, don't save. Stop instead (reliability decision).

**Auto topic creation:** turn it off in `docker-compose.yml` (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`) before the producer runs? *(Decided 2026-12-30.)*

- My decision:
  - **Off on the broker:** `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` in `docker-compose.yml`. Topics are only ever created explicitly with `kafka-topics.sh`.
  - **Producer startup check:** before connecting to Wikimedia, ask the broker for metadata (`list_topics`) and exit non-zero, naming the topic, if `raw` or `raw-dlq` is missing.
- Reasoning:
  - With the default (`true`), a misspelled topic name silently creates a new topic with broker defaults (1 partition, 7 days, 1 GB segments). Events go where nobody reads them, which is a silent loss.
  - Turning it off on the broker protects every client (producer, consumer, `kcat`, UI). The client-side setting (`allow.auto.create.topics`) only protects one program, and only matters if the broker allows auto-creation anyway.
  - With it off, a missing topic becomes a delivery error after a ~30 s metadata wait, and the producer stops (reliability decision). The startup check fails in seconds instead, before any events are read.
  - **Rejected:** off in the producer only (other clients can still create topics); leaving it on (relies on noticing stray topics); no startup check (slower, less clear failure).
- Cost: every topic must be created by hand, including after `down -v`. The README's first-run steps must list both topics.

## Tests

**Test G: events land in `raw`.** Run the producer for a minute against the live stream, then check the topic in the UI.

- Steps:
- Result: (message count, the key on a few messages, and whether messages with the same key are in the same partition)

**Test H: graceful shutdown.** Press Ctrl+C while the producer is busy. Are events still in the buffer sent before it exits?

- Steps:
- Result:

**Test I: restart and resume.** Stop the producer, wait a minute, start it again. Does it resume from the saved token? Check for gaps and duplicates by `meta.id`.

- Steps:
- Result:

**Test J: Kafka goes away.** Run `docker compose stop kafka` while the producer runs, wait, then `docker compose start kafka`. What does the producer do, and what reaches the topic?

- Steps:
- Result:

## Checklist

- [ ] Settle the design decisions above.
- [x] Add the runtime dependencies (`requests-sse`, a Kafka client), after confirming them. `requests-sse` 0.5.3, `confluent-kafka` 2.16.2 (2026-12-30).
- [x] Create the `raw-dlq` topic: 3 partitions, 7 days, 5 GB per partition, 256 MB segments (decided above). Created 2026-12-30 with `kafka-topics.sh --create --topic raw-dlq --partitions 3 --replication-factor 1 --config retention.ms=604800000 --config retention.bytes=5368709120 --config segment.bytes=268435456` (via `docker exec kafka … --bootstrap-server kafka:19092`). `--describe` confirmed `PartitionCount: 3`, `ReplicationFactor: 1`, all three configs, and `Leader: 1` for partitions 0–2. A `down -v` deletes it; re-run the command afterwards.
- [x] Add `state/` (resume token file) to `.gitignore`. Done 2026-12-30; `git check-ignore` confirms `state/producer_token.json` is ignored.
- [x] Set `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` in `docker-compose.yml`, recreate the container (`docker compose up -d`), and confirm with `kcat -b localhost:9092 -t no-such-topic -P` that writing to a missing topic now fails. Done 2026-12-30: `up -d` recreated `kafka` (volume kept). `kafka-configs.sh --describe` shows `auto.create.topics.enable=false` from `STATIC_BROKER_CONFIG`, overriding the default `true`. `kcat` → `Delivery failed for message: Broker: Unknown topic or partition`.
- [x] README: add `raw-dlq` to the first-run topic steps. Done 2026-12-30: section renamed "Create the topics (first run only)"; "Check from the host" now creates the `test` scratch topic explicitly, since auto-creation is off.
- [ ] Connect to EventStreams with `requests-sse`, sending the project's User-Agent.
- [ ] Write the producer in `src/wikistream/`: `logging` aliased as `log`, type hints, small functions, every exception path handled.
- [ ] Unit tests using the recorded fixture (no network): key building, message serialization, token handling.
- [ ] Run it against the live stream; see events in `raw` in the Kafka UI.
- [ ] Run tests G–J and record the results.
- [ ] Document how to run the producer in the README.
- [ ] Answer the homework questions.
- [ ] Self-check against the goal, then set `CLAUDE.md` → **Current milestone: 4 — Consumer**.

## Homework questions

1. What do `acks=0`, `acks=1` and `acks=all` mean? With one broker and replication factor 1, which differences disappear?
2. What does an idempotent producer prevent, and what kind of duplicate does it **not** prevent? (Think of re-reading the source after a crash.)
3. A send returns before the message is written. What is in the producer's buffer when you press Ctrl+C, and what must happen before the process exits?
4. `linger.ms` and `batch.size`: what do they trade against each other?
5. Where should the resume token live, and when is it saved relative to Kafka's acknowledgement? Walk through a crash at each point.
6. Kafka is down for 5 minutes while the producer keeps reading Wikimedia. What happens to those events, and what should the producer do?
7. Why build the key from the event (`wiki:title`)? What should happen to an event with no `title`?
8. Why is auto topic creation risky for a producer, and how would you notice it happened?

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

**Message format:** what goes in the key, value and headers? What about events without a `title`?

- My decision:
- Reasoning:

**Producer reliability settings:** `acks`, idempotence, retries, compression. *(Part of decision #7.)*

- My decision:
- Reasoning:

**Resume token:** where is it stored, when is it saved relative to Kafka's ack, and how often?

- My decision:
- Reasoning:

**Auto topic creation:** turn it off in `docker-compose.yml` (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`) before the producer runs?

- My decision:
- Reasoning:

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

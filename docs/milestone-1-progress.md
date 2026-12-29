# Milestone 1 — Explore the source: progress notes

**Goal (from [PLAN.md](PLAN.md)):** I can describe the event schema, events/sec, and the event ID / resume mechanism without looking it up.

**Status:** complete (2026-12-29). Next: [milestone 2 — Infra](milestone-2-progress.md).

**Last updated:** 2026-12-29

## Table of contents

- [Done so far](#done-so-far)
- [Test commands and results](#test-commands-and-results)
- [Remaining to finish milestone 1](#remaining-to-finish-milestone-1)
- [Homework questions](#homework-questions)
- [Self-check](#self-check)

## Done so far

- **Tooling:** git identity set; pre-commit hooks installed (sort imports → format → lint → ty); `ruff.toml` with I, E, D, F, W, ANN rules (Google docstrings, D104 ignored); `.mcp.json` and `data/` git-ignored.
- **Explored the raw stream** with `curl -N` and the EventStreams CodePen. I saw the SSE framing (`event:` / `id:` / `data:` / `:ok` heartbeat) and the event fields.
- **Measured volume** (60 s sample, 2026-12-28 ~21:15 UTC): ~49 events/s, ~1.36 KB/event, ~40 GB/week uncompressed. CodePen showed 42.1/s.
- **Documented findings** in the [README](../README.md#source-wikimedia-eventstreams): endpoint, message format, key fields, volume.
- **Prediction made:** missed events are *recoverable, with a limit*.
- **Resume test A, done:**
  - Saved a token at **T1 = 21:37:24 UTC** and waited until **T2 = 21:39:20 UTC**.
  - Finding: the token's `codfw` entry is a **timestamp** (`1798493843914` ms = 21:37:23.914 UTC), the event time of the last event seen. `eqiad` had `offset: -1` (no events from that datacenter).
  - Step 5 (2026-12-29 ~15:52 UTC, ~18 h after T1, **with** token): first `dt` = `2026-12-28T21:37:23.956Z`, just after the token's timestamp. Resume works, and history is at least ~18 h.
  - Step 6 (**without** token): first `dt` = `2026-12-29T15:52:07Z`, i.e. now (live end of the stream).

## Test commands and results

To repeat any test, open a terminal and set the variables:

```sh
UA="wikistream-learning-bot/0.1 (https://github.com/agbulosk/wikimedia-streaming-pipeline)"
URL="https://stream.wikimedia.org/v2/stream/recentchange"
```

**Test B — find the history limit.** Run once per `since=` value and note the first `dt`. Is it the time you asked for, or later?

```sh
curl -sN -H "User-Agent: $UA" "$URL?since=2026-12-28T20:00:00Z" | grep -m3 -o '"dt":"[^"]*"'
```

| Run | `since=` | Back | First `dt` |
|---|---|---|---|
| 1 | `2026-12-28T20:00:00Z` | ~20 h | `20:02:42Z` (then `20:02:48`, `20:04:05`) |
| 2 | `2026-12-27T20:00:00Z` | 2 days | `20:02:22Z` (then `20:02:50`, `20:04:47`) |
| 3 | `2026-12-22T20:00:00Z` | 7 days | `20:00:41Z` (then `20:00:41`, `20:03:02`) |
| 4 | `2026-11-29T20:00:00Z` | 30 days | **`2026-12-22T12:41:35Z`**: cut off; oldest available event |

**Finding (2026-12-29 ~16:00 UTC):** history goes back about **7 days**. The oldest event available was ~7 d 3 h old, so the limit isn't an exact cut-off.

Dates 2–4 are measured back from 2026-12-29. If you resume on a later date, shift them again. Press `Ctrl + C` if a command seems stuck.

**Open questions from these runs (answered 2026-12-29):**

**Q1. Run 1: at ~49 events/s, why are the first three events minutes apart instead of milliseconds?**

Evidence: `timestamp`, `meta.dt` and the token's timestamp all agreed (within 1 ms), so there was no clock mismatch. The first 10 replayed events were all from `eqiad`, about one per minute. Counting the first 2,000 with `uniq -c` showed two blocks: 781 `eqiad`, then 1,219 `codfw`.

Answer:
1. The replay sent the quiet `eqiad` topic's backlog first, as one block, and `eqiad` only produces about one event a minute. The busy `codfw` events from 20:00 came after all 781 `eqiad` events.
2. Within one topic, events arrive in time order; across the two topics there is no ordering, and a replay can deliver one topic's whole backlog before the other's. (Batch equivalent: `UNION ALL` of two sorted queries with no `ORDER BY` across them.)
3. For the pipeline: I can't assume events arrive in event-time order, especially after a replay. A consumer that closes an hour's file once it sees a later `meta.dt` will get late events for files it already closed. Feeds homework Q6 and design decision 4.

Visual explainer: [Replay order explained](https://claude.ai/artifact/3vh3yRGUTSSjoT7Lq4sn4q) (public; also linked from the README).

**Q2. Test A: could resuming send the last event you saw again? At-most-once or at-least-once?**

Evidence: the token's timestamp is always the event's `meta.dt` + 1 ms. The docs say the server starts at the first event at or after the given timestamp.

Answer: the +1 ms means the last event (A) isn't resent. But another event in the same topic with the *same* millisecond (B) would be skipped. A gap can't be fixed later; a duplicate can (dedupe on `meta.id`). So I prefer **at-least-once** delivery plus dedup downstream over at-most-once. Inferred from observation, not confirmed in the server's code.

Follow-ups for later milestones:
- Milestone 3: the producer builds the `Last-Event-ID` header itself. How could it get "exact time" behaviour from the server's +1 ms token?
- Dedup on `meta.id` is needed anyway: a crash between receiving an event and saving the token also replays events (homework Q11, design decision 6).
- The risk is small (same topic, same millisecond, disconnect exactly between them) but it's a silent loss.

## Remaining to finish milestone 1

- [x] Test A: steps 5 and 6.
- [x] Test B: the four `since=` runs (limit ≈ 7 days).
- [x] Answer the two open questions under Test B.
- [x] Compare the limit you find with the [EventStreams docs](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service). Docs: "likely between 7 and 31 days", no guarantee; silent start at oldest event is measured, not documented.
- [x] Second rate sample at a busier time (e.g. a weekday, European/US daytime) using the reproduce command in the README. Tue 2026-12-29 ~16:00 UTC (holiday week): 2469 events / 60 s ≈ **41/s**, avg 1307 B/event, ≈ 32 GB/week.
- [x] Read Wikimedia's User-Agent policy and confirm the `UA` string above meets it. Meets the `<client>/<version> (<contact>)` format; website contact is allowed. Added "bot" (recommended convention) → `wikistream-learning-bot/0.1`. Later: add the library part (e.g. `pywikibot/x`) in milestone 3.
- [x] Answer the homework questions below (answers folded under each question).
- [x] Update the README's "Open items" with the resume results (new "Resume and history" section).
- [x] Optional: save a few dozen raw events as a test fixture (outside `data/`). `tests/resources/recentchange_sample.sse`: 50 raw SSE events (2026-12-29, all `codfw`; 26 edit, 18 categorize, 4 log, 2 new; 11 bot) plus one `:ok` heartbeat.
- [x] Self-check against the goal (see [Self-check](#self-check)), then set `CLAUDE.md` → **Current milestone: 2 — Infra**.

## Homework questions

Some of them feed the open design decisions in [PLAN.md](PLAN.md#open-design-decisions). Each answer is folded: try the question first, then click **Answer** to check. Answers are based on this milestone's measurements and the fixture `tests/resources/recentchange_sample.sse`. Answers about later milestones (8–11) are starting positions to test then, not final decisions.

### Source mechanics

**1. How is consuming an SSE stream different from calling a REST API in a batch job?**

<details><summary>Answer</summary>

- **REST in a batch job:** you send a request, get a response, and the connection closes. You choose the range (a date, a page), the job ends, and rerunning it is easy.
- **SSE:** one HTTP connection stays open and the server *pushes* events as they happen. There is no end and no "done". Your code has to run continuously, survive disconnects, and resume using the `id:` token.
- **Batch analogy:** `SELECT` on a table vs `tail -f` on a log file that never stops growing.

</details>

**2. The `id:` line has one entry per datacenter (`eqiad`, `codfw`). What does the server do with it when you send it back as `Last-Event-ID`? Why is a timestamp safer than an offset across two datacenters?**

<details><summary>Answer</summary>

- The server sets a starting position for **each topic separately**: for an `offset` entry it starts at that exact Kafka offset; for a `timestamp` entry it asks Kafka for the first message at or after that time.
- Offsets are local to one datacenter's Kafka topic. An offset from `eqiad` means nothing in `codfw`, and becomes useless if traffic moves to the other datacenter. A timestamp means the same moment everywhere, so it still works after a switch.
- Seen in test A: the token had a `timestamp` for `codfw` and `offset: -1` for `eqiad` (no events seen from it yet).

</details>

**3. Why does a long-lived connection need heartbeats like `:ok`?**

<details><summary>Answer</summary>

- Proxies, load balancers and home routers close connections that look idle. Regular `:ok` comments keep traffic flowing so the connection stays open.
- They let the client tell a **quiet stream** from a **dead connection**: if no bytes at all (not even a heartbeat) arrive for N seconds, reconnect with the last token. This matters for quiet topics like `eqiad`.

</details>

**4. Predictions for the resume tests: (a) where will the first `dt` land in test A? (b) how far back will `since=` go in test B?**

<details><summary>Answer (measured)</summary>

- **(a)** Right after the last event seen: first `dt` was `21:37:23.956`, token was `21:37:23.914`. It still worked ~18 h later.
- **(b)** About **7 days**: asking for 30 days back on 12-29 ~16:00 UTC started at `2026-12-22T12:41Z`. No error; the stream silently starts at the oldest event it still has. The docs say "likely between 7 and 31 days", with no guarantee.

</details>

### Event fields

**5. Which of `meta.id`, `id` and `meta.request_id` is the true unique key? What do the other two identify?** *(Feeds decision 6: duplicates.)*

<details><summary>Answer</summary>

- **`meta.id`** is the unique key: a UUID per event. Use it to deduplicate. All 50 in the fixture are unique.
- **`id`** (`rcid`, recent-change ID) is unique only **within one wiki**. `enwiki` and `dewiki` can have the same number.
- **`meta.request_id`** identifies the HTTP request that caused the change. One request can produce several events (e.g. an edit plus its `categorize` events). In the fixture, 4 request IDs are shared by more than one event.

</details>

**6. Which is event time: `timestamp` or `meta.dt`? Which would you partition Parquet by?** *(Feeds decision 4.)*

<details><summary>Answer</summary>

- **`timestamp`** is event time: when the change happened in MediaWiki (Unix seconds).
- **`meta.dt`** is when the event entered Wikimedia's event pipeline (ms precision). In the fixture it is 0.3–12.8 s after `timestamp`.
- **Partition by the UTC date of `timestamp`.** Daily partitions are never "closed", so late or replayed events (see [Replay order explained](https://claude.ai/artifact/3vh3yRGUTSSjoT7Lq4sn4q)) are written as new files into the right older date. Hourly partitions would hit the late-data problem far more often.

</details>

**7. Which fields would you actually keep? Filter in the producer or downstream, and what do you lose with each?** *(Feeds decision 2.)*

<details><summary>Answer</summary>

- **Keep:** `meta.id`, `meta.dt`, `timestamp`, `type`, `wiki`, `server_name`, `title`, `namespace`, `user`, `bot`, `comment`, and `length` / `revision` when present.
- **Drop:** `parsedcomment` (an HTML copy of `comment`, and large), `notify_url`, `title_url`, `server_url`, `server_script_path`, `$schema`.
- **Where:** the producer sends events **raw** to Kafka (topic `raw`), and the consumer picks the columns when writing Parquet.
  - Filtering in the producer saves Kafka disk, but anything dropped is gone for good once Wikimedia's ~7-day history moves past it.
  - Filtering downstream costs more disk, but you can change your mind and reprocess from Kafka.

</details>

### Volume and capacity

**8. If a bot pushes 300 events/s for a minute, which part of the pipeline is overwhelmed first?** *(Backpressure.)*

<details><summary>Answer</summary>

- That's ~18,000 events, ~23 MB in one minute (6–7× normal).
- **The producer goes first**, because the Wikimedia → producer hop has no buffer. If the producer waits for Kafka to confirm each event before reading the next, it falls behind.
- If it falls far enough behind, TCP backpressure slows the stream, and Wikimedia may drop the connection. The producer then resumes from its token.
- Kafka is the buffer: it absorbs the burst easily. Consumer lag grows for a while, then recovers. Decoupling the two sides is Kafka's job.

</details>

**9. To bring ~40 GB/week down: retention, compression, filtering, or not running 24/7? What does each cost you?** *(Feeds decision 10.)*

<details><summary>Answer</summary>

| Option | Saves | Costs |
|---|---|---|
| Compression (Kafka `lz4`/`zstd`, Parquet's columnar compression) | A lot: JSON compresses well | A little CPU |
| Shorter Kafka retention | Kafka disk, directly | A smaller window to replay after a consumer outage or bug |
| Filtering fields or events | Disk everywhere downstream | That data is lost for good |
| Not running 24/7 | Everything | Gaps; outages over ~7 days can't be backfilled |

Start with compression plus a short retention (hours to a day or two). They cost the least. The ~40 GB figure is uncompressed JSON; Parquet output will be much smaller.

</details>

**10. With 1-hour Kafka retention and a consumer that is down for 2 hours, what happens?**

<details><summary>Answer</summary>

- Kafka deletes old data (in whole segments, so roughly after an hour). The consumer's saved offset now points at data that no longer exists.
- On restart, the consumer's `auto.offset.reset` setting decides: `earliest` jumps to the oldest message left and **silently skips ~1 hour**; `latest` skips **everything** it missed.
- The only way to get the missing hour back is to backfill from Wikimedia with `since=` (within its ~7 days). Same "silent start at the oldest event" behaviour you saw in test B.

</details>

### Looking ahead to the producer (milestone 3)

**11. Where should the producer save the last event ID? Should it save it before or after Kafka acknowledges the event? Walk through a crash in each case.**

<details><summary>Answer</summary>

- **Where:** somewhere durable that survives a restart: a small file on the host (written to a temp file, then renamed, so a crash never leaves half a file), or inside Kafka alongside the event itself.
- **Save before the ack:** crash after saving the token but before Kafka has the event → on restart you resume after it → **event lost** (at-most-once).
- **Save after the ack:** crash after Kafka has the event but before saving the token → on restart you resume from the older token → **event sent twice** (at-least-once) → deduplicate on `meta.id`.
- **Choose after.** Saving every N events or every few seconds means fewer writes but more duplicates after a crash, and still no loss.

</details>

**12. If the producer is down longer than the history window, what's lost, and how would you detect it?**

<details><summary>Answer</summary>

- **Lost:** every event older than the oldest one Wikimedia still keeps (~7 days). The server gives **no error**: it just starts at the oldest event it has (measured in test B).
- **Detect it:** on reconnect, compare the first event's time with the saved token's time. If the gap is bigger than a threshold, log a warning or emit a metric ("data gap from X to Y").
- **Also:** count events per hour in DuckDB to spot holes, and alert when the producer has been down for a long time.

</details>

## Self-check

Goal: describe the event schema, events/sec, and the resume mechanism without looking them up.

- **Schema:** SSE messages with `event:`, `id:` (resume token), `data:` (one JSON event) and `:ok` heartbeats. Each event has `meta.id` (unique key), `meta.dt` (pipeline time), `timestamp` (event time), `type` (`edit`, `categorize`, `log`, `new`, …), `wiki` / `server_name`, `title`, `user`, `bot`, `comment` and more.
- **Rate:** roughly **40–50 events/s**, ~1.3 KB each, ~32–40 GB/week uncompressed. Bot activity drives bursts more than time of day.
- **Resume:** the `id:` token holds one position per datacenter topic (a timestamp or an offset). Sending it back as `Last-Event-ID` resumes right after the last event seen; `?since=` replays from a time. History is ~7 days, with no error beyond that. Replays aren't in time order across the two topics, and resuming is at-least-once in practice, so deduplicate on `meta.id`.

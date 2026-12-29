# Milestone 1 — Explore the source: progress notes

**Goal (from [PLAN.md](PLAN.md)):** I can describe the event schema, events/sec, and the event ID / resume mechanism without looking it up.

**Last updated:** 2026-12-29

## Table of contents

- [Done so far](#done-so-far)
- [Resume here](#resume-here)
- [Remaining to finish milestone 1](#remaining-to-finish-milestone-1)
- [Homework questions](#homework-questions)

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

## Resume here

Open a terminal and set the variables:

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
- [ ] Answer the homework questions below in your own words.
- [x] Update the README's "Open items" with the resume results (new "Resume and history" section).
- [x] Optional: save a few dozen raw events as a test fixture (outside `data/`). `tests/resources/recentchange_sample.sse`: 50 raw SSE events (2026-12-29, all `codfw`; 26 edit, 18 categorize, 4 log, 2 new; 11 bot) plus one `:ok` heartbeat.
- [ ] Self-check against the goal, then set `CLAUDE.md` → **Current milestone: 2 — Infra**.

## Homework questions

Answer in your own words. Some of them feed the open design decisions in [PLAN.md](PLAN.md#open-design-decisions).

**Source mechanics**

1. How is consuming an SSE stream different from calling a REST API in a batch job?
2. The `id:` line has one entry per datacenter (`eqiad`, `codfw`). What does the server do with it when you send it back as `Last-Event-ID`? Why is a timestamp safer than an offset across two datacenters?
3. Why does a long-lived connection need heartbeats like `:ok`?
4. Predictions for the resume tests: (a) where will the first `dt` land in test A? (b) how far back will `since=` go in test B?

**Event fields**

5. Which of `meta.id`, `id` and `meta.request_id` is the true unique key? What do the other two identify? *(Feeds decision 6: duplicates.)*
6. Which is event time: `timestamp` or `meta.dt`? Which would you partition Parquet by? *(Feeds decision 4.)*
7. Which fields would you actually keep? Filter in the producer or downstream, and what do you lose with each? *(Feeds decision 2.)*

**Volume and capacity**

8. If a bot pushes 300 events/s for a minute, which part of the pipeline is overwhelmed first? *(Backpressure.)*
9. To bring ~40 GB/week down: retention, compression, filtering, or not running 24/7? What does each cost you? *(Feeds decision 10.)*
10. With 1-hour Kafka retention and a consumer that is down for 2 hours, what happens?

**Looking ahead to the producer (milestone 3)**

11. Where should the producer save the last event ID? Should it save it before or after Kafka acknowledges the event? Walk through a crash in each case.
12. If the producer is down longer than the history window, what's lost, and how would you detect it?

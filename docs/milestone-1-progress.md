# Milestone 1 — Explore the source: progress notes

**Goal (from [PLAN.md](PLAN.md)):** I can describe the event schema, events/sec, and the event ID / resume mechanism without looking it up.

**Last updated:** 2026-12-28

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
- **Resume test A, partly done:**
  - Saved a token at **T1 = 21:37:24 UTC** and waited until **T2 = 21:39:20 UTC**.
  - Finding: the token's `codfw` entry is a **timestamp** (`1798493843914` ms = 21:37:23.914 UTC), the event time of the last event seen. `eqiad` had `offset: -1` (no events from that datacenter).

## Resume here

Open a terminal and set the variables. The token below is the one saved at T1, so test A can continue from it.

```sh
UA="wikistream-learning/0.1 (https://github.com/agbulosk/wikimedia-streaming-pipeline)"
URL="https://stream.wikimedia.org/v2/stream/recentchange"
ID='[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":-1},{"topic":"codfw.mediawiki.recentchange","partition":0,"timestamp":1798493843914}]'
```

**Test A, step 5 — reconnect with the token.** Predict first: what should the first `dt` be?

```sh
curl -sN -H "User-Agent: $UA" -H "Last-Event-ID: $ID" "$URL" | grep -m3 -o '"dt":"[^"]*"'
```

**Test A, step 6 — control without the token** (`dt` should be about now):

```sh
curl -sN -H "User-Agent: $UA" "$URL" | grep -m3 -o '"dt":"[^"]*"'
```

**Test B — find the history limit.** Run once per `since=` value and note the first `dt`. Is it the time you asked for, or later?

```sh
curl -sN -H "User-Agent: $UA" "$URL?since=2026-12-28T20:00:00Z" | grep -m3 -o '"dt":"[^"]*"'
```

| Run | `since=` | Back | First `dt` |
|---|---|---|---|
| 1 | `2026-12-28T20:00:00Z` | ~hours | |
| 2 | `2026-12-26T20:00:00Z` | 2 days | |
| 3 | `2026-12-21T20:00:00Z` | 7 days | |
| 4 | `2026-11-28T20:00:00Z` | 30 days | |

If you resume on a later date, shift these dates so they're measured back from that day. Press `Ctrl + C` if a command seems stuck.

## Remaining to finish milestone 1

- [ ] Test A: steps 5 and 6 (above).
- [ ] Test B: the four `since=` runs. Compare the limit you find with the [EventStreams docs](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service).
- [ ] Second rate sample at a busier time (e.g. a weekday, European/US daytime) using the reproduce command in the README.
- [ ] Read Wikimedia's User-Agent policy and confirm the `UA` string above meets it.
- [ ] Answer the homework questions below in your own words.
- [ ] Update the README's "Open items" with the resume results.
- [ ] Optional: save a few dozen raw events as a test fixture (outside `data/`).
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

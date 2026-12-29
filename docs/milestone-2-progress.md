# Milestone 2 — Infra: progress notes

**Goal (from [PLAN.md](PLAN.md)):** `docker-compose.yml` runs Kafka in KRaft mode with a volume; I can create a topic and send/read a test message from my host.

**Status:** in progress (started 2026-12-29).

**Last updated:** 2026-12-29

## Table of contents

- [Inputs from milestone 1](#inputs-from-milestone-1)
- [Concepts to learn](#concepts-to-learn)
- [Design decisions to settle](#design-decisions-to-settle)
- [Tests (predict first)](#tests-predict-first)
- [Checklist](#checklist)
- [Homework questions](#homework-questions)

## Inputs from milestone 1

From [milestone-1-progress.md](milestone-1-progress.md):

- Rate: ~40–50 events/s, ~1.3 KB/event, ~32–40 GB/week uncompressed.
- Wikimedia keeps ~7 days of history, so a producer outage under that can be backfilled.
- Homework answers 9 (shrinking disk use) and 10 (short retention + consumer downtime) feed decision #10 below.

## Concepts to learn

Diagrams of this part of the pipeline, plus how a laptop setup differs from an industry one: [milestone-2-architecture.md](milestone-2-architecture.md).

| Concept | Why it matters here |
|---|---|
| KRaft mode (no ZooKeeper) | How a single Kafka node manages itself |
| Broker, topic, partition, offset | The basic units you'll create and read |
| Retention (time and size) and log segments | Bounds disk use; decides how long the consumer can be down |
| Listeners and advertised listeners | Lets a client on your host reach Kafka inside Docker |
| Named volumes, `down` vs `down -v` | Whether topic data survives a restart |
| Replication factor | What a single-broker setup gives up |

## Design decisions to settle

Write the decision and the reasoning before configuring it.

**Kafka image (decided 2026-12-29):** `apache/kafka:4.4.0`

- **Why this image:** official image from the Apache Kafka project; standard JVM Kafka, so what I learn transfers anywhere; settings match the Apache Kafka docs; KRaft single-node (broker + controller combined) by default; updated with every Kafka release.
- **Why this tag:** newest stable release (published 2026-10-22), built for `arm64` (Apple Silicon). Pinned instead of `latest` so the image can't change underneath me. 4.4.1 was still a release candidate when chosen.
- **Rejected:**
  - `apache/kafka-native`: experimental, local testing only, no JVM tooling.
  - `confluentinc/cp-kafka`: Confluent's packaging, with its own version numbers and env-var style; its extras aren't needed here.
  - `bitnami/kafka`: free images moved to `bitnamilegacy` and no longer updated.
- **Watch out for:**
  - The default data folder is `/tmp/kraft-combined-logs`. Mount the named volume there, or set Kafka's data path and mount that path instead, or Test C fails.
  - Tutorials written for Confluent or Bitnami images use different env-var names. Check which image a guide uses before copying settings.

**#1 Topic design:** how many partitions for the `raw` topic? What is the message key, and what ordering does it give?

- My decision:
- Reasoning:

**#10 Retention:** what retention fits my laptop, based on measured events/s × event size?

- My decision:
- Reasoning:

## Tests (predict first)

Write your prediction before running each test.

**Test C: restart.** Send a message, run `docker compose down`, then `docker compose up`. Is the message still there?

- Prediction: **Yes, if Kafka's data folder is on a named volume.** `down` deletes the containers and the network but keeps named volumes. `up` creates a new Kafka container and mounts the same volume, so Kafka finds its topics and messages again. Without a volume, the messages lived inside the container and would be lost with it. Check with `docker volume ls` before and after. (Written after a walkthrough of containers vs volumes; see [the diagrams](milestone-2-architecture.md#4-lifecycle-what-each-command-keeps).)
- Result:

**Test D: restart with `-v`.** Same as test C, but with `docker compose down -v`.

- Prediction:
- Result:

**Test E: host access.** Send and read a message from a client on your host, not from inside the container.

- Prediction (what could stop it from connecting?):
- Result:

**Test F: retention.** Create a throwaway topic with a very short retention, write a few messages, and wait. When do they disappear?

- Prediction:
- Result:

## Checklist

- [x] Choose a Kafka image that supports KRaft: `apache/kafka:4.4.0` (see [Design decisions](#design-decisions-to-settle)).
- [ ] Write `docker-compose.yml`: one KRaft broker, a named volume, listeners reachable from the host.
- [ ] Optional: add a Kafka UI service.
- [ ] Settle decisions #1 and #10 (above).
- [ ] Create the `raw` topic with the chosen partitions and retention.
- [ ] Send and read a test message from the host.
- [ ] Run tests C–F and record the results.
- [ ] Document how to start and stop Kafka in the README.
- [ ] Answer the homework questions.
- [ ] Self-check against the goal, then set `CLAUDE.md` → **Current milestone: 3 — Producer**.

## Homework questions

Answer in your own words.

1. What does KRaft replace, and why is a single combined broker/controller fine for a laptop?
2. Batch analogy: if a topic is like a table, what are a partition and an offset like?
3. When a consumer reads a message, is it deleted? How is a Kafka topic different from a queue?
4. What's the difference between `docker compose down` and `docker compose down -v` for your topic data?
5. Why does a client on your host need a different address than a client inside the Docker network? *(Advertised listeners.)*
6. Retention by time vs by size: which one actually bounds your disk? Why doesn't Kafka delete messages at exactly the retention time? *(Segments.)*
7. With ~45 events/s on one laptop, how many partitions do you need? What does your choice of message key do to ordering? *(Decision #1.)*
8. With replication factor 1, what do you lose if the broker's volume is deleted or corrupted? Is that acceptable for this project?

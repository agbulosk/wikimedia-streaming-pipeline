# Milestone 2 — Infra: progress notes

**Goal (from [PLAN.md](PLAN.md)):** `docker-compose.yml` runs Kafka in KRaft mode with a volume; I can create a topic and send/read a test message from my host.

**Status:** complete (2026-12-29). Next: [milestone 3 — Producer](milestone-3-progress.md).

**Last updated:** 2026-12-29

## Table of contents

- [Inputs from milestone 1](#inputs-from-milestone-1)
- [Concepts to learn](#concepts-to-learn)
- [Design decisions to settle](#design-decisions-to-settle)
- [Tests (predict first)](#tests-predict-first)
- [Checklist](#checklist)
- [Homework questions](#homework-questions)
- [Self-check](#self-check)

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

**#1 Topic design (decided 2026-12-29):** how many partitions for the `raw` topic? What is the message key, and what ordering does it give?

- My decision: **3 partitions; key = `wiki` + `:` + `title`** (e.g. `enwiki:Python`). Replication factor 1 (single broker).
- Reasoning:
  - **Partitions:** ~45 events/s (bursts maybe 300/s) is far below what one partition handles, so throughput doesn't decide it. 3 partitions let up to 3 consumers in a group share the work, so milestones 4–5 can show consumer groups and rebalancing; 1 partition would show nothing. Partitions can be added later but never removed, and adding them remaps keys (breaking per-key order for existing data), so choose now.
  - **Key:** the same key always goes to the same partition, in order. `wiki:title` gives **per-page ordering** (all changes to one page in the order the producer sent them) and spreads evenly across millions of pages.
    - Rejected: no key (no ordering, nothing to learn); `meta.id` (unique, so no useful ordering, and Kafka doesn't dedupe by key); `wiki` alone (skewed: a few wikis dominate one partition).
  - **Limit:** order is "as received". Milestone 1 showed the source isn't ordered across datacenters, so this isn't a guaranteed true edit order. Dedup on `meta.id` stays the consumer's job.

**#10 Retention (decided 2026-12-29):** what retention fits my laptop, based on measured events/s × event size?

- My decision (topic-level settings on `raw`):

  | Setting | Value |
  |---|---|
  | `retention.ms` | `172800000` (2 days) |
  | `retention.bytes` | `5368709120` (5 GB **per partition** → 15 GB max for 3 partitions) |
  | `segment.bytes` | `268435456` (256 MB) |

- Reasoning:
  - Volume: ~45 events/s × ~1.3 KB ≈ 5 GB/day uncompressed, so 2 days ≈ 10 GB. Producer compression (milestone 3) should cut this further.
  - 2 days covers a weekend with the Mac off or the consumer broken. Longer outages can be backfilled from Wikimedia's ~7-day history with `since=`.
  - `retention.bytes` is a safety cap for bursts. It's per partition, so the total is 3 × 5 GB.
  - Kafka deletes whole segments only. The 1 GB default would take most of a day to fill per partition, so deletion would be coarse. 256 MB keeps the topic's size close to the settings.
  - Worst case ≈ 15 GB + one open segment per partition (~0.75 GB), well under the 64 GB Docker Desktop disk cap.
  - Set per topic, not broker-wide, so they apply only to `raw` and show in `kafka-topics --describe`. Kafka's internal topics keep their defaults.

## Tests (predict first)

Write your prediction before running each test.

**Test C: restart.** Send a message, run `docker compose down`, then `docker compose up`. Is the message still there?

- Prediction: **Yes, if Kafka's data folder is on a named volume.** `down` deletes the containers and the network but keeps named volumes. `up` creates a new Kafka container and mounts the same volume, so Kafka finds its topics and messages again. Without a volume, the messages lived inside the container and would be lost with it. Check with `docker volume ls` before and after. (Written after a walkthrough of containers vs volumes; see [the diagrams](milestone-2-architecture.md#4-lifecycle-what-each-command-keeps).)
- Result (2026-12-29, pass 1 of `docker-compose.yml`): **prediction confirmed.**
  - Created topic `test`, sent `hello before restart`, and read it back (control check: 1 message).
  - `docker compose down` removed the `kafka` container and the network, and didn't touch the volume. `docker volume ls` still listed `wikimedia-streaming-pipeline_kafka-data`.
  - `docker compose up -d` created a new container and network, with no "Volume … Creating" line: it reused the existing volume.
  - Reading from the beginning printed `hello before restart` again (1 message).
  - Side finding: the image declares `VOLUME` for `/etc/kafka/secrets` and `/mnt/shared/config` too, so Docker creates two anonymous volumes per container. They aren't reused after `down` → `up` and are left behind unused; clean up with `docker volume prune`.
  - Noise to ignore: the console consumer ends with `ERROR … TimeoutException` when `--timeout-ms` expires; the `[error][cds]` lines at startup are a disabled Java startup optimisation, not a Kafka error.

**Test D: restart with `-v`.** Same as test C, but with `docker compose down -v`.

- Prediction:
  1. Will the `test` topic still exist after `down -v` → `up`? **No.**
  2. Will `hello before restart` still be readable? **No.**
  3. What will `docker volume ls` show after `down -v`, and after `up`?
     - (a) After `down -v`: **none of the four**: not the named `kafka-data`, not the current container's 2 anonymous volumes, and not the 2 left behind by the first container.
     - (b) After `up`: *(not answered)*
- Result: **skipped (2026-12-29).** Understood from the walkthrough: `down -v` deletes the named volume, so all topics, messages and committed consumer offsets are gone, with no confirmation prompt. Can be run later on throwaway data.

**Test E: host access.** Send and read a message from a client on your host, not from inside the container.

Client: **`kcat`** (`brew install kcat`), a small command-line Kafka client built on librdkafka. No Java and no project dependency; `kcat -L` shows the addresses Kafka advertises.

- Prediction (what could stop it from connecting?):
  - Step 1, pass 1 config (no published port): `kcat -b localhost:9092 -L` → **connection refused**, because no port is published.
- Result:
  - Step 1: **prediction confirmed.** Every attempt on `127.0.0.1:9092` (IPv4) and `[::1]:9092` (IPv6) failed with `Connection refused (after 0ms)`. kcat retried for ~5 s, then gave up: `Failed to acquire metadata: Local: Broker transport failure`. "Refused" in 0–1 ms means nothing on the Mac listens on 9092 at all, as opposed to a timeout, where something is there but doesn't answer.
  - Steps 2–3 (publish the port but keep advertising `kafka:19092`): skipped. With that setup, `-L` works but sending or reading fails, because the Mac can't resolve `kafka`.
  - Step 4, the fix: a third listener `EXTERNAL://:9092`, advertised as `localhost:9092`, with port `9092:9092` published. `INTERNAL` stays `kafka:19092` for containers, and `CONTROLLER` stays on 9093.
    - `kcat -b localhost:9092 -L` → `broker 1 at localhost:9092 (controller)`; topics `test` and `__consumer_offsets` (50 partitions, auto-created when the Test C console consumer committed offsets).
    - `echo "hello from my mac" | kcat -b localhost:9092 -t test -P` → sent (no output).
    - `kcat -b localhost:9092 -t test -C -e` → `hello before restart` (sent inside the container) and `hello from my mac`; end of topic at offset 2. **Host send and read work.** Both listeners share the same data.

**Test F: retention.** Create a throwaway topic with a very short retention, write a few messages, and wait. When do they disappear?

- Prediction:
- Result: **skipped (2026-12-29).** Decision #10 will be settled on paper from milestone 1's measurements instead.

## Checklist

- [x] Choose a Kafka image that supports KRaft: `apache/kafka:4.4.0` (see [Design decisions](#design-decisions-to-settle)).
- [x] Write `docker-compose.yml`: one KRaft broker, a named volume, listeners reachable from the host. (`CONTROLLER` 9093, `INTERNAL` `kafka:19092`, `EXTERNAL` `localhost:9092`.)
- [x] Optional: add a Kafka UI service. `kafbat/kafka-ui:v1.5.1` (maintained continuation of provectus kafka-ui; newest stable release, 2026-11-20, `arm64` build), at http://localhost:8080, bound to `127.0.0.1` (no login). It reaches Kafka through the `INTERNAL` listener `kafka:19092`. `docker compose ps` (2026-12-29): `kafka` on `127.0.0.1:9092->9092/tcp`, `kafka-ui` on `127.0.0.1:8080->8080/tcp`, both up.
- [x] Settle decisions #1 and #10 (above): 3 partitions, key `wiki:title`; 2 days / 5 GB per partition / 256 MB segments.
- [x] Create the `raw` topic with the chosen partitions and retention. Created 2026-12-29 with `kafka-topics.sh --create --topic raw --partitions 3 --replication-factor 1 --config retention.ms=172800000 --config retention.bytes=5368709120 --config segment.bytes=268435456` (run via `docker exec kafka … --bootstrap-server kafka:19092`). `--describe` confirmed `PartitionCount: 3`, `ReplicationFactor: 1`, all three configs, and `Leader: 1` for partitions 0–2. A `down -v` deletes it; re-run the command afterwards.
- [x] Send and read a test message from the host (kcat, topic `test`).
- [x] Run tests C–F and record the results. (C and E done; D and F skipped.)
- [x] Bind the published port to `127.0.0.1` so other devices on the network can't reach the unauthenticated Kafka. (Recreate the container with `docker compose up -d` to apply; `docker compose ps` should show `127.0.0.1:9092->9092/tcp`.)
- [x] Document how to start and stop Kafka in the README ([Running Kafka locally](../README.md#running-kafka-locally)).
- [x] Answer the homework questions (answers folded under each question).
- [x] Self-check against the goal (see [Self-check](#self-check)), then set `CLAUDE.md` → **Current milestone: 3 — Producer**.

## Homework questions

Each answer is folded: try the question first, then click **Answer**. Answers draw on this milestone's tests (C and E) and decisions (#1 and #10).

**1. What does KRaft replace, and why is a single combined broker/controller fine for a laptop?**

<details><summary>Answer</summary>

- **It replaces ZooKeeper**, a separate system that older Kafka used to store cluster metadata (brokers, topics, partition leaders, configs) and to pick the controller. Kafka 4.0 removed ZooKeeper support entirely.
- **With KRaft, Kafka stores that metadata itself**, in an internal log (`__cluster_metadata`, seen on the volume) that a group of **controllers** keeps in agreement using the Raft protocol. One system to run instead of two.
- **One combined node is fine on a laptop:** a controller group of 1 can't survive a failure, but nothing here needs to. In production you run 3 dedicated controllers so a majority (2) survives losing one.

</details>

**2. Batch analogy: if a topic is like a table, what are a partition and an offset like?**

<details><summary>Answer</summary>

- **Topic** ≈ an append-only table (`raw`).
- **Partition** ≈ one shard of that table. The shard is chosen by a **hash of the key**, not by date, so every row with the same key (`enwiki:Python`) always lands in the same shard, in order.
- **Offset** ≈ a row number within one shard: 0, 1, 2… It only ever increases, is never reused, and only means something together with its partition. Test E read `test` partition 0 up to offset 2.

</details>

**3. When a consumer reads a message, is it deleted? How is a Kafka topic different from a queue?**

<details><summary>Answer</summary>

- **No.** Reading only moves the consumer group's **committed offset** (stored in `__consumer_offsets`, which appeared after the first console consumer ran). The message stays until **retention** removes it. In this milestone, `test` was read several times and the messages were still there each time.
- **A classic queue** (e.g. SQS, RabbitMQ) removes a message once a consumer acknowledges it, and each message goes to one consumer.
- **A Kafka topic is a log:** many consumer groups can read the same data independently, each at its own pace, and any of them can rewind to an earlier offset to re-read.

</details>

**4. What's the difference between `docker compose down` and `docker compose down -v` for your topic data?**

<details><summary>Answer</summary>

- **`down`** removes the containers and the network but keeps named volumes. Topics, messages and consumer offsets survive, and `up` reattaches the same volume. Test C confirmed this.
- **`down -v`** also deletes the named volume (and the containers' anonymous volumes). Everything Kafka stored is gone, with no prompt, and the `raw` topic must be created again.

</details>

**5. Why does a client on your host need a different address than a client inside the Docker network?** *(Advertised listeners.)*

<details><summary>Answer</summary>

- A client connects in two steps: first to the **bootstrap** address it was given, then to the address Kafka **advertises** for the broker that leads each partition.
- That advertised address must work **from where the client is**:
  - `kafka` is a hostname that only exists on the compose network. The Mac can't resolve it.
  - `localhost` means "this machine". On the Mac it reaches Kafka through the published port; inside a container it would mean the container itself.
- So Kafka has two listeners: `INTERNAL` advertises `kafka:19092` for containers, and `EXTERNAL` advertises `localhost:9092` for the Mac. Test E showed "connection refused" with no published port, then sending and reading worked once `EXTERNAL` was added.

</details>

**6. Retention by time vs by size: which one actually bounds your disk? Why doesn't Kafka delete messages at exactly the retention time?** *(Segments.)*

<details><summary>Answer</summary>

- **Size bounds the disk.** `retention.bytes` caps each partition (5 GB × 3 = 15 GB for `raw`). Time (`retention.ms`) bounds **age**, but how much disk 2 days takes depends on the traffic: a burst could fill far more than expected within the window. Kafka applies whichever limit is hit first.
- **Kafka deletes whole segment files, not single messages:**
  - The **active** segment (the one being written) is never deleted.
  - A closed segment is deleted only once its **newest** message is older than `retention.ms`, or when the partition is over `retention.bytes` by at least a whole segment.
  - The check runs periodically (every 5 minutes by default), not continuously.
- So data can live up to about retention + one segment's span + one check interval. That's why `raw` uses 256 MB segments instead of the 1 GB default.

</details>

**7. With ~45 events/s on one laptop, how many partitions do you need? What does your choice of message key do to ordering?** *(Decision #1.)*

<details><summary>Answer</summary>

- **For throughput, 1 is enough:** one partition handles thousands of messages per second. `raw` uses **3** so up to 3 consumers in a group can share the work and rebalancing can be observed in milestones 4–5. Partitions can be added later but never removed, and adding them remaps keys.
- **The key decides the partition**, so all messages with the same key are in one partition, in the order sent. Key `wiki:title` gives **per-page ordering** and spreads evenly. With no key, messages spread out and have no ordering between them. There's never ordering **across** partitions.

</details>

**8. With replication factor 1, what do you lose if the broker's volume is deleted or corrupted? Is that acceptable for this project?**

<details><summary>Answer</summary>

- **You lose everything Kafka held:** all topics, every message not yet written to Parquet, and the consumer groups' committed offsets. The broker going down also means the topic is unavailable, with no other copy to take over.
- **Acceptable here:**
  - It's a learning setup on one laptop.
  - Kafka is a **buffer**, not the system of record: the Parquet files in `./data/` are the durable output.
  - Recent events can be re-fetched from Wikimedia's ~7-day history with `since=`.
- In production you'd use replication factor 3 across brokers, with `min.insync.replicas=2` and `acks=all`, so losing one disk loses nothing (see [the comparison table](milestone-2-architecture.md#this-project-vs-an-industry-deployment)).

</details>

## Self-check

Goal: `docker-compose.yml` runs Kafka in KRaft mode with a volume; I can create a topic and send/read a test message from my host.

- **KRaft with a volume:** `apache/kafka:4.4.0` runs one combined broker and controller. Its data folder `/var/lib/kafka/data` is on the named volume `kafka-data`, so topics and messages survive `docker compose down` → `up` (Test C). `down -v` deletes them.
- **Reaching it:** three listeners. `CONTROLLER` (9093) is Kafka's own traffic; `INTERNAL` (`kafka:19092`) is for containers like the UI; `EXTERNAL` (`localhost:9092`, published on `127.0.0.1` only) is for programs on the Mac. A client connects to the bootstrap address, then to whatever Kafka advertises, so each listener advertises an address that works from where its clients are (Test E).
- **Topic, send and read:** `raw` was created with 3 partitions (key `wiki:title` for per-page order), 2-day / 5 GB-per-partition retention and 256 MB segments. From the Mac, `kcat` sent to and read from `test`. Reading doesn't delete: consumers track offsets in `__consumer_offsets`, and retention deletes whole segments.

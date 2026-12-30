# Glossary

Plain-language definitions of the terms used in this project, with a batch equivalent where one helps. "M1", "M2"… is the milestone where the term first came up. Design decisions and their reasoning are in [DECISIONS.md](DECISIONS.md).

**Last updated:** 2026-12-30 (milestone 3)

## Table of contents

- [Streaming concepts](#streaming-concepts)
- [Delivery and reliability](#delivery-and-reliability)
- [The source: Wikimedia EventStreams and SSE](#the-source-wikimedia-eventstreams-and-sse)
- [Kafka: core](#kafka-core)
- [Kafka: storage and retention](#kafka-storage-and-retention)
- [Kafka: producer](#kafka-producer)
- [Kafka: consumer](#kafka-consumer)
- [Kafka: networking](#kafka-networking)
- [Kafka: tools and ecosystem](#kafka-tools-and-ecosystem)
- [Docker](#docker)
- [Storage and querying](#storage-and-querying)

## Streaming concepts

| Term | Meaning | Batch equivalent / notes |
|---|---|---|
| **Stream** | Data that keeps arriving with no end. Your code runs continuously instead of finishing. (M1) | `tail -f` on a log file vs `SELECT` on a table |
| **Event** | One record in a stream: here, one change on a wiki (an edit, a new page, a log entry…). (M1) | One row |
| **Producer** | A program that writes events to Kafka. Here, the milestone 3 program: it reads from Wikimedia and writes to the `raw` topic. (M2) | The extract-and-load step |
| **Consumer** | A program that reads events from Kafka. Here, the milestone 4 program that writes Parquet. Your producer is also a *consumer of Wikimedia's stream*. (M2) | The transform-and-load step |
| **Event time** | When the thing actually happened. Here, `timestamp`. (M1) | The business date column |
| **Arrival time** (processing time) | When your pipeline received the event. Can be seconds to days after event time (after a replay). (M1) | Load timestamp / `_ingested_at` |
| **Late data** | Events that arrive after you've already written output for their time period. (M1) | A correction arriving after the daily partition was loaded |
| **Replay** / **backfill** | Re-reading older events from the source, e.g. with `since=` or a saved token. (M1) | Re-running a job for past dates |
| **Backpressure** | What happens when a downstream step can't keep up: buffers fill, and something must slow down, wait or drop data. (M1) | A load job that can't finish before the next run starts |
| **Buffer** | Memory or storage that holds events between two steps running at different speeds. Kafka is the big buffer between producer and consumer. (M1) | A staging table |
| **Decoupling** | Producer and consumer don't depend on each other's speed or uptime, because Kafka sits between them. (M1) | Staging area between extract and load |
| **Micro-batch** | Collecting a small group of events in memory and writing them together, e.g. one Parquet file. (M1) | A tiny batch job, run very often |
| **Flush** | Writing what's in memory out to its destination. Kafka's producer `flush()` sends the buffer; the consumer flushes events to a Parquet file. (M1) | Commit |
| **Flush policy** | The rule that triggers a flush: count, time, size, or a mix. (M1, decision #3) | Batch size / schedule |
| **Throughput** vs **latency** | How much data per second vs how long one event takes to get through. Batching raises throughput and adds latency. (M3) | Rows per hour vs freshness |

## Delivery and reliability

| Term | Meaning | Batch equivalent / notes |
|---|---|---|
| **Delivery semantics** | The guarantee about how many times each event ends up in the output after failures. (M1, decision #7) | |
| **At-most-once** | Each event arrives 0 or 1 times: no duplicates, but crashes can **lose** events silently. (M1) | |
| **At-least-once** | Each event arrives 1 or more times: no loss, but crashes can cause **duplicates**. This project's choice. (M1) | Re-running a failed load without truncating first |
| **Exactly-once** | Each event arrives exactly once. Hard end to end; usually at-least-once plus dedup or idempotent writes. (M1) | |
| **Deduplication** (dedup) | Removing repeated events, here by `meta.id`. (M1) | `ROW_NUMBER() … = 1` / `MERGE` on a key |
| **Idempotent** | Doing it twice has the same effect as once. (M3) | `MERGE`/upsert instead of `INSERT` |
| **Checkpoint** | A saved position you can restart from. The resume token and committed offsets are both checkpoints. (M3) | |
| **High-water mark** (watermark) | The furthest point you've *safely* processed. Only move it after the write is confirmed. (M3) | "Last loaded `updated_at`" in an incremental load |
| **Atomic write** | Writing a file so a crash leaves either the old version or the new one, never half: write a temp file, fsync it, rename it over the original. Used for the resume token file. (M3) | Swap-in of a fully loaded table |
| **fsync** | Forcing the operating system to put a file's data on disk now, instead of keeping it in its memory cache for a while. (M3) | |
| **Checkpoint interval** | How often the position is saved. Shorter means smaller replays after a crash but more pauses and writes. Here: every 5 s. (M3) | Commit frequency |
| **Contiguous acked prefix** | The latest event for which every earlier event is also confirmed. The safe point to save the token when acks arrive out of order. (M3) | |
| **Graceful shutdown** | On Ctrl+C, finishing in-flight work (flush, save position) before exiting. (M1, decision #8) | |
| **Dead-letter queue** (DLQ) | A separate place (e.g. a topic) for events that fail validation, so they don't stop the pipeline and aren't silently dropped. (M1, decision #9) | Rejects / error table |
| **Poison pill** | An event that crashes the program every time it's processed. If the program crashes on it and resumes from before it, it crashes again, forever. (M3) | A bad row that fails every rerun |
| **Backfill from a DLQ** | After fixing the code, replaying the stored bad events through it, instead of re-fetching them from the source. (M3) | Reprocessing a rejects table |
| **CDC** (change data capture) | Streaming a database's changes from its transaction log. The resume position is a log position: Postgres LSN, MySQL binlog position, MongoDB change-stream resume token. (M3) | Incremental load on `updated_at`, but from the log |
| **Snapshot + deltas** | Feeds without replay: take a full snapshot, then apply numbered changes. A gap in the sequence numbers means take a new snapshot. (M3) | Full reload after an incremental load fails |
| **Webhook** | The source pushes each event to your HTTP endpoint and retries until you answer OK. No position you can resume from. (M3) | |
| **Failure mode** | A specific way things go wrong (crash, restart, disconnect, duplicate, loss). (M1) | |

## The source: Wikimedia EventStreams and SSE

| Term | Meaning | Notes |
|---|---|---|
| **EventStreams** | Wikimedia's public HTTP service that streams live wiki changes. This project reads `recentchange`. (M1) | Built on Wikimedia's own Kafka |
| **`recentchange`** | The stream of all changes on all Wikimedia wikis, ~40–50 events/s. (M1) | |
| **SSE** (Server-Sent Events) | A standard way for a server to push events over one long-lived HTTP connection. Each message has text lines like `event:`, `id:`, `data:`. (M1) | REST: request → response → closed. SSE: stays open |
| **`data:` line** | The event itself, as one line of JSON. (M1) | |
| **`id:` line** | The **resume token**: your position in the stream, sent just before `data:`. Not part of the JSON. (M1) | |
| **`event:` line** | The SSE event type, e.g. `message`. (M1) | |
| **Heartbeat** (`:ok`) | An SSE comment line sent regularly so idle connections aren't closed, and so a quiet stream can be told apart from a dead connection. Not an event. (M1) | |
| **Resume token** | Your position in Wikimedia's stream: one entry per datacenter topic, with a timestamp or offset. Your producer sends it back **to Wikimedia** to continue where it left off. Kafka never reads it; it's copied into a header only so the producer can find it after a restart. Arrives on the SSE `id:` line, not inside the event JSON. (M1, M3) | High-water mark |
| **`Last-Event-ID`** | The HTTP header you send the resume token in when reconnecting. (M1) | |
| **`since=`** | URL parameter to start the stream from a time instead of a token. Silently starts at the oldest event if you ask for more than ~7 days. (M1) | `WHERE dt >= …` |
| **History window** | How far back Wikimedia keeps events (measured ~7 days; docs say 7–31, no guarantee). (M1) | Source retention |
| **Datacenter** (`eqiad`, `codfw`) | Wikimedia's two main datacenters, each with its own Kafka topic. Events across the two aren't in time order. (M1) | |
| **In-process reconnect** vs **restart** | A dropped connection while your program keeps running (the client library remembers the last `id:`) vs your program dying (only a token saved to disk helps). (M3) | |
| **`meta.id`** | UUID unique to each event. The dedup key. (M1) | Primary key |
| **`id`** (rcid) | Recent-change ID; unique only within one wiki. (M1) | |
| **`meta.request_id`** | ID of the HTTP request that caused the change; one request can produce several events. (M1) | |
| **`meta.dt`** | When the event entered Wikimedia's pipeline (ms precision). (M1) | |
| **`timestamp`** | Event time: when the change happened (Unix seconds). (M1) | |
| **`meta.topic` / `partition` / `offset`** | Where the event sits in *Wikimedia's* Kafka, not yours. (M3) | |
| **`wiki`** / **`title`** | Which wiki (e.g. `itwiki`) and which page. Together they form this project's Kafka key. (M1, M2) | |
| **`revision.old` → `revision.new`** | The page's previous and new version IDs for an edit. (M3) | |
| **`$schema`** | The event's schema name and version. (M1) | |
| **User-Agent** | The header identifying your client to Wikimedia, required by its policy: `<client>/<version> (<contact>)`. (M1) | |
| **`requests-sse`** | Small SSE client library. This project's source client: it gives the `id:` on every message. Version 0.5.3 drops comment lines (heartbeats) and reconnects on its own, forever. (M3) | |
| **`MessageEvent`** | What `requests-sse` gives your loop for each SSE message: `type`, `data` (text), `last_event_id` (the resume token). (M3) | |
| **Pywikibot** | Wikimedia's Python bot framework, with its own EventStreams client. Considered, not chosen. (M3) | |
| **Fixture** | Recorded real events (`tests/resources/recentchange_sample.sse`) used in unit tests instead of the live network. (M1) | Test data file |

## Kafka: core

| Term | Meaning | Batch equivalent / notes |
|---|---|---|
| **Kafka** | A distributed, durable log for streams of messages. The buffer between producer and consumer. (M2) | |
| **Broker** | A Kafka server. Stores partitions and answers producers and consumers. Here: one, in the Docker container at `localhost:9092`. (M2) | The database server |
| **Cluster** | A group of brokers working together. Here: one broker. (M2) | |
| **Controller** | The node that manages cluster metadata (which broker leads which partition, topic configs). Combined with the broker here. (M2) | |
| **KRaft** | Kafka's built-in way to manage metadata, using the Raft protocol. Replaced ZooKeeper (removed in Kafka 4.0). (M2) | |
| **ZooKeeper** | The separate system older Kafka needed for metadata. Not used here. (M2) | |
| **Raft** | An agreement (consensus) protocol: a group of nodes agree on one log. A majority must be alive. (M2) | |
| **Topic** | A named stream of messages, e.g. `raw`. (M2) | An append-only table |
| **Partition** | One shard of a topic. Order is guaranteed only *within* a partition. `raw` has 3. (M2) | A shard, chosen by hash of the key |
| **Offset** | A message's position in one partition: 0, 1, 2… Never reused. (M2) | Row number within a shard |
| **Message** (record) | One entry in a topic: a **key**, a **value**, **headers**, and a timestamp. (M2) | A row |
| **Key** | Bytes that decide the partition (by hash). Same key → same partition → in order. Here: `wiki:title`. (M2) | Distribution / shard key |
| **Null key** | A message with no key. The producer picks a partition itself, so there's no ordering with other messages. Used here for events with no `title`. (M3) | |
| **Value** | The message body. Here: the event JSON. (M2) | The row's data |
| **Headers** | Optional key/value metadata on a message, separate from the value: e.g. the resume token or arrival time. (M3) | Audit columns |
| **Leader** | The broker responsible for a partition; clients read and write through it. (M2) | |
| **Replication factor** | How many copies of each partition exist on different brokers. Here: 1 (no failover). (M2) | |
| **Replicas** / **ISR** (in-sync replicas) | In `--describe`: the brokers holding a copy of a partition, and those fully caught up with the leader. Here both are just broker `1`. (M3) | |
| **ELR** (eligible leader replicas) | Kafka 4.x: replicas that dropped out of the ISR but are still safe to become leader. Empty with one broker. (M3) | |
| **`min.insync.replicas`** | With `acks=all`, how many copies must have a message before it's acked. Production: 2 of 3. (M2) | |
| **Auto topic creation** (`auto.create.topics.enable`) | Kafka creating a topic, with broker defaults, the first time a client uses its name. Default `true`. Risk: a typo silently creates a new topic. Turned off on this project's broker. (M2, M3) | |
| **`allow.auto.create.topics`** | The client-side switch for auto topic creation. Only matters if the broker allows it, and only protects that one client. (M3) | |
| **Metadata request** / **`list_topics`** | A client asking the broker which topics and partitions exist. Used for the producer's startup check. (M3) | |
| **Broker defaults** | Settings a topic gets when none are given: here 1 partition (`num.partitions`), 7-day retention, 1 GB segments. (M3) | |
| **Hot partition** / **skew** | One partition getting far more traffic than the others, e.g. if the key were `wiki` alone. (M2) | Data skew |

## Kafka: storage and retention

| Term | Meaning | Notes |
|---|---|---|
| **Retention** | How long Kafka keeps messages. Reading does **not** delete them; only retention does. (M2) | Partition expiry / TTL |
| **`retention.ms`** | Maximum age (here 2 days). (M2) | |
| **`retention.bytes`** | Maximum size **per partition** (here 5 GB). (M2) | |
| **Log segment** | One file holding a chunk of a partition. Retention deletes whole segments, never single messages. (M2) | |
| **Active segment** | The segment currently being written; never deleted. (M2) | |
| **`segment.bytes`** | Size at which a segment closes and a new one starts (here 256 MB). (M2) | |
| **`segment.ms`** | Maximum age of the active segment before Kafka starts a new one (default 7 days). On a quiet topic this, not `segment.bytes`, decides when old data can be deleted. (M3) | |
| **`__consumer_offsets`** | Kafka's internal topic storing consumer groups' committed offsets. (M2) | |
| **`__cluster_metadata`** | KRaft's internal metadata log. (M2) | |
| **Tiered storage** | Moving older segments to object storage (e.g. S3) for long retention. Production only. (M2) | |
| **Log** vs **queue** | A Kafka topic is a log: many groups read it independently and can rewind. A queue (SQS, RabbitMQ) removes a message once it's handled. (M2) | |

## Kafka: producer

| Term | Meaning | Notes |
|---|---|---|
| **Serialization** | Turning the key and value into bytes. Kafka only stores bytes. (M3) | |
| **Encoding** (UTF-8) | How text becomes bytes. Must be the same every time, or one page could hash to two partitions. (M3) | |
| **Partitioner** | The producer step that picks a partition from the key's hash, before the message enters the buffer. (M3) | |
| **Producer ID** / **sequence number** | How idempotence works: each batch carries the producer's ID and a per-partition sequence number, and the broker drops one it has already written, or one that arrives out of order. (M3) | |
| **Delivery report queue** | Where librdkafka puts each message's result (ack or error) until `poll()` or `flush()` runs your callback. (M3) | |
| **`produce()`** | Puts a message into the producer's memory buffer and returns *immediately*. Not yet written. (M3) | |
| **Ack** (acknowledgement) | The broker confirming it wrote a message. Until then, the message exists only in your process's memory. (M3) | The `COMMIT` returning OK |
| **`acks`** (`0`, `1`, `all`) | When the broker acks: never waits / after the leader writes / after all in-sync replicas write. (M3) | |
| **Delivery callback** | Your function, called with success (partition + offset) or an error once a message's fate is known. Where you safely advance the resume token. (M3) | |
| **`poll()`** | In `confluent-kafka`, runs pending delivery callbacks. If you never call it, callbacks never run. (M3) | |
| **`flush()`** | Blocks until every buffered message is acked or failed. Needed before exit and for checkpointing. (M3) | |
| **Out-of-order acks** | Acks for messages in different partitions can come back in a different order than you sent them. (M3) | |
| **Retries** | The producer resending a message after a temporary error. (M3) | |
| **Idempotent producer** (`enable.idempotence`) | Stops Kafka-side duplicates caused by the producer's own retries. Does **not** stop duplicates from re-reading the source after a crash. (M3) | |
| **Batching** (`linger.ms`, `batch.size`) | Waiting a little (`linger.ms`) or until a size (`batch.size`) to send several messages at once. Higher throughput, a bit more latency. (M3) | |
| **`compression.type`** | Compressing batches (e.g. `lz4`, `zstd`) to save network and disk. (M3) | |
| **`delivery.timeout.ms`** (`message.timeout.ms`) | How long a message may wait and retry before its callback reports failure (default 5 min). Here: covers a short Kafka outage. (M3) | |
| **Producer buffer** (`queue.buffering.max.messages` / `.kbytes`) | The memory queue `produce()` writes into (default 100,000 messages / 1 GB). (M3) | |
| **`BufferError`** | Raised by `produce()` when the buffer is full. Backpressure: call `poll()` to let deliveries finish, then retry. (M3) | |
| **zstd** / **lz4** / **gzip** / **snappy** | Compression codecs. zstd: best ratio; lz4: fastest. Kafka compresses whole batches. (M3) | |
| **In-flight** | Messages sent but not yet acked. (M3) | |

## Kafka: consumer

| Term | Meaning | Notes |
|---|---|---|
| **Consumer group** | Consumers sharing one name that split a topic's partitions between them. Each partition goes to one member. (M2) | |
| **Rebalancing** | Reassigning partitions when a group member joins or leaves. (M2) | |
| **Committed offset** | A group's saved position per partition: "everything before this is done". The consumer's version of the resume token. (M2) | High-water mark |
| **`auto.offset.reset`** | Where to start when there's no valid committed offset: `earliest` (oldest left) or `latest` (only new). (M1) | |
| **Consumer lag** | How far behind the newest message a consumer group is. (M1) | Backlog |
| **Fetch** | A consumer asking a broker for messages from an offset onwards. (M2) | |

## Kafka: networking

| Term | Meaning | Notes |
|---|---|---|
| **Bootstrap server** | The first address a client connects to, to learn about the cluster (`localhost:9092`). (M2) | |
| **Listener** | An address and port Kafka listens on. Here: `CONTROLLER` (9093), `INTERNAL` (`kafka:19092`, for containers), `EXTERNAL` (`localhost:9092`, for the Mac). (M2) | |
| **Advertised listener** | The address Kafka tells clients to use after bootstrap. Must work from where the client is. (M2) | |
| **Binary protocol** | Kafka's own TCP protocol. Not HTTP, so you need a Kafka client library. (M3) | Like a database wire protocol |

## Kafka: tools and ecosystem

| Term | Meaning | Notes |
|---|---|---|
| **Kafka client library** | The driver your Python code uses to talk to Kafka. Here: `confluent-kafka`. (M3) | Like `psycopg` or JDBC |
| **librdkafka** | The C library behind `confluent-kafka`, `kcat`, and the Go/.NET/Node clients. (M3) | |
| **`confluent-kafka`** | Python wrapper around librdkafka. This project's Kafka client. Its core is compiled C, so a debugger can't step into it. (M3) | |
| **`kafka-python`** | Pure-Python Kafka client. Considered, not chosen. (M3) | |
| **`kcat`** | Command-line Kafka client (formerly kafkacat), built on librdkafka. Used in M2 tests. (M2) | |
| **`kafka-topics.sh`** | Kafka's own script to create and describe topics. (M2) | |
| **Kafka UI** | Web UI for browsing topics and messages (`kafbat/kafka-ui`, http://localhost:8080). (M2) | |
| **Kafka Connect** | Kafka's framework for moving data in and out with configurable connectors instead of custom code. Tracks positions for you. (M3) | Off-the-shelf ELT connectors |
| **Kafka Streams** / **Flink** | JVM frameworks for processing data between topics. (M3) | |
| **Redpanda** | A Kafka-compatible broker (no JVM); Kafka clients work with it unchanged. (M3) | |
| **Amazon Kinesis** / **Google Pub/Sub** | Managed cloud streaming services with ideas similar to Kafka's (Kinesis: shards and sequence numbers). (M3) | |
| **Schema registry** | A service storing message schemas (Avro, Protobuf) and enforcing compatibility. Production; not used here. (M2) | |
| **MirrorMaker 2** | Copies topics between clusters for disaster recovery. (M2) | |

## Docker

| Term | Meaning | Notes |
|---|---|---|
| **Image** | A packaged, read-only template for a container, e.g. `apache/kafka:4.4.0`. (M2) | |
| **Tag** | The version label on an image (`4.4.0`). Pinned instead of `latest` so it can't change underneath you. (M2) | |
| **Container** | A running instance of an image. Disposable. (M2) | |
| **Volume** (named) | Storage managed by Docker that outlives containers. Kafka's data lives on `kafka-data`. (M2) | |
| **Anonymous volume** | A volume Docker creates without a name (from the image's `VOLUME` lines); not reused after `down` → `up`. (M2) | |
| **Docker Compose** | Runs several containers from one `docker-compose.yml`. (M2) | |
| **`up` / `stop` / `start` / `down` / `down -v`** | Create and start / pause / resume / remove containers (keep volumes) / remove containers **and volumes**. (M2) | |
| **Published port** | A container port reachable from the Mac (`127.0.0.1:9092`). (M2) | |
| **Compose network** | The private network containers share; names like `kafka` only resolve inside it. (M2) | |
| **Docker Desktop VM** | On a Mac, containers run inside a hidden Linux virtual machine. (M2) | |
| **System prerequisite** | A tool installed outside Python (Docker), documented in the README rather than in `pyproject.toml`. (M3) | |

## Storage and querying

| Term | Meaning | Notes |
|---|---|---|
| **Parquet** | Columnar file format with built-in compression. This project's output. (M1) | |
| **Disk partitioning** | Splitting output files into folders by a column, e.g. by date. Not the same thing as a Kafka partition. (M1, decision #4) | Hive-style partitions |
| **DuckDB** | In-process SQL engine that can query Parquet files directly. (M1) | SQLite for analytics |
| **Raw / landing zone** (bronze) | Data stored as received, so you can reprocess after a bug. The `raw` topic plays this role. (M3) | Bronze layer |
| **Iceberg** | A table format on top of Parquet files (snapshots, schema evolution). Mentioned as a possible future sink. (M1) | |

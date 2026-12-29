# Milestone 2 — Infra: process definition diagrams

How the Kafka part of the pipeline works on this project's setup (one Mac, Docker Desktop, Kafka in KRaft mode), and how it differs from an industry deployment. Diagrams are [Mermaid](https://mermaid.js.org/) and render on GitHub.

These match `docker-compose.yml` as of 2026-12-29: `apache/kafka:4.4.0`, data on the named volume `kafka-data` at `/var/lib/kafka/data`, and three listeners (`CONTROLLER` 9093, `INTERNAL` `kafka:19092`, `EXTERNAL` `localhost:9092`, published on `127.0.0.1` only).

## Table of contents

- [1. Architecture: where everything runs](#1-architecture-where-everything-runs)
- [2. Process: what `docker compose up` does](#2-process-what-docker-compose-up-does)
- [3. Message path: send, store, read](#3-message-path-send-store-read)
- [4. Lifecycle: what each command keeps](#4-lifecycle-what-each-command-keeps)
- [Pitfalls to check](#pitfalls-to-check)
- [This project vs an industry deployment](#this-project-vs-an-industry-deployment)

## 1. Architecture: where everything runs

```mermaid
flowchart LR
    wm["Wikimedia EventStreams<br/>(internet)"]

    subgraph mac["Your Mac (host)"]
        prod["Producer<br/>uv run, milestone 3"]
        cli["Test client<br/>milestone 2"]
        cons["Consumer<br/>uv run, milestone 4"]
        data[("./data/<br/>Parquet files")]

        subgraph vm["Docker Desktop: Linux VM"]
            subgraph net["Compose network"]
                kafka["Kafka container<br/>KRaft: broker + controller<br/>in one process"]
                ui["Kafka UI container<br/>optional"]
            end
            vol[("Named volume<br/>Kafka data")]
        end
    end

    wm -->|"SSE"| prod
    prod -->|"EXTERNAL listener<br/>localhost:9092"| kafka
    cli <-->|"EXTERNAL listener"| kafka
    kafka -->|"EXTERNAL listener"| cons
    cons --> data
    ui -->|"INTERNAL listener<br/>kafka:19092"| kafka
    kafka <-->|"mounted at<br/>/var/lib/kafka/data"| vol
```

- **On your Mac directly:** the producer, consumer and test client (run with `uv run`), and the Parquet output in `./data/`.
- **Inside Docker Desktop's Linux VM:** the Kafka container, the optional UI, and the named volume holding Kafka's data.
- **Two ways in, called listeners:** programs on your Mac reach Kafka through a port published to `localhost`; containers on the compose network reach it by container name. Kafka has to *advertise* the right address to each, or clients connect once and then fail.

## 2. Process: what `docker compose up` does

```mermaid
flowchart TD
    A["docker compose up"] --> B{"Named volume<br/>already exists?"}
    B -- "No" --> C["Create an empty volume"]
    B -- "Yes" --> D["Reuse the existing volume"]
    C --> E["Create the Kafka container<br/>and mount the volume at its data folder"]
    D --> E
    E --> F{"Data folder already<br/>formatted for KRaft?"}
    F -- "No: first run" --> G["Format storage with a cluster ID<br/>(the image usually does this)"]
    F -- "Yes" --> H["Load existing topics,<br/>log segments and offsets"]
    G --> I["Controller and broker start,<br/>listeners open"]
    H --> I
    I --> J["Ready: create topics,<br/>send and read messages"]
```

The "Yes" branches are what Test C checks: after `down` and `up`, Docker reuses the volume and Kafka loads what was already there.

## 3. Message path: send, store, read

```mermaid
sequenceDiagram
    participant P as Producer / test client (Mac)
    participant K as Kafka broker (container)
    participant V as Named volume
    participant C as Consumer (Mac)

    P->>K: send key + value to topic raw
    K->>V: append to the partition's log segment file
    K-->>P: ack with partition + offset
    C->>K: fetch from offset N
    K->>V: read segment files
    K-->>C: messages N, N+1, ...
    C->>K: commit offset (consumer group)
    K->>V: store committed offset in __consumer_offsets
    Note over K,V: Retention runs in the background and deletes<br/>whole old segment files, not single messages
```

- Reading does **not** delete messages. Only retention does. That makes a Kafka topic a log, not a queue.
- Committed consumer offsets live in an internal Kafka topic, so they're on the volume too: `down -v` resets them along with the data.

## 4. Lifecycle: what each command keeps

```mermaid
stateDiagram-v2
    [*] --> Running: up - creates the volume the first time
    Running --> Stopped: stop
    Stopped --> Running: start - same container, same data
    Running --> Removed: down - containers deleted, volume kept
    Removed --> Running: up - new container, same volume
    Running --> Wiped: down -v - containers and volume deleted
    Wiped --> Running: up - new container, new empty volume
```

| Command | Containers | Named volume | Messages and offsets | Test |
|---|---|---|---|---|
| `stop` → `start` | kept | kept | kept | — |
| `down` → `up` | recreated | kept | kept | C |
| `down -v` → `up` | recreated | **deleted** | **gone** | D |

## Pitfalls to check

- **Where does your image write data?** The volume must be mounted at the folder Kafka actually writes to. `apache/kafka` defaults to `/tmp/kraft-combined-logs`, a folder its non-root user can't use with a fresh volume. This project sets `KAFKA_LOG_DIRS=/var/lib/kafka/data`, which the image prepares, and mounts the volume there. Setting any `KAFKA_*` variable also drops the image's default config, so every required setting is in `docker-compose.yml`.
- **Advertised listeners:** if a host client connects but then times out, Kafka is probably advertising an address that only works inside Docker.
- **Docker Desktop disk limit:** volumes count toward it (Settings → Resources). At ~32–40 GB/week uncompressed, retention matters.
- **Your Mac sleeps:** Docker Desktop's VM and the producer pause. On wake, the producer's SSE connection is gone and must resume with its token (milestone 1).

## This project vs an industry deployment

The concepts are the same; the scale, safety and operations are not.

| Area | This project (personal Mac) | Typical industry setup |
|---|---|---|
| Brokers | 1 | 3 or more, spread across racks or availability zones |
| Controllers (KRaft) | Combined with the broker in one process | 3 dedicated controller nodes, separate from brokers |
| Replication factor | 1: one copy, no failover | 3, with `min.insync.replicas=2` and producers using `acks=all` |
| What a disk failure costs | All Kafka data | Nothing: other replicas take over |
| Where it runs | Docker Compose in Docker Desktop's VM | Kubernetes with an operator (e.g. Strimzi), VMs, or a managed service (Amazon MSK, Confluent Cloud, Aiven) |
| Storage | Named volume inside one disk image | Dedicated disks per broker, often with tiered storage to object storage (e.g. S3) for long retention |
| Retention | Hours to a day or two, sized to laptop disk | Days to weeks, or longer with tiered storage |
| Uptime | Only while the Mac is awake | 24/7, with rolling upgrades and no downtime |
| Network | Plaintext on `localhost` | Private networking, TLS everywhere |
| Security | No authentication | SASL or mTLS authentication, ACLs per topic and client |
| Data format | Raw JSON | Schemas (Avro or Protobuf) in a schema registry, with compatibility rules |
| Monitoring | Kafka UI, logs | Metrics in Prometheus/Grafana or Datadog, alerts on consumer lag, under-replicated partitions and disk |
| Producer and consumer | `uv run` on the host | Containers on Kubernetes, scaled out, deployed by CI/CD |
| Configuration | `docker-compose.yml` | Infrastructure as code (Terraform, Helm), reviewed and versioned |
| Disaster recovery | None | Replication to another cluster or region (e.g. MirrorMaker 2) |
| Cost and ownership | Free; you are the whole team | Platform team runs it; cost tracked per topic or team |

**What carries over unchanged:** topics, partitions, keys, offsets, consumer groups, retention, delivery semantics and the crash-and-restart reasoning. That's why a single-broker laptop setup is a fair place to learn them.

**What to say about it in the README (milestone 7):** this is a single-broker, replication-factor-1 setup for learning; it trades durability and availability for simplicity, and the table above is what would change for production.

# Milestone 1: Kafka basics and tool check

No containers run in this milestone. You learn the vocabulary and confirm your
machine is ready. Every later milestone uses these words.

## 1. Concepts in plain language (with our shop)

**Record (message, event).** One entry in Kafka. It has:
- a **key** (optional bytes, for example `customer-42`),
- a **value** (bytes, for example JSON `{"orderId":1001,"status":"PAID"}`),
- **headers** (small key/value metadata, for example `source=web`),
- a **timestamp**, and,
- once written, a **partition** and an **offset**.

Kafka stores bytes. It never parses your JSON. Serializers (on the producer)
and deserializers (on the consumer) turn objects into bytes and back.

**Topic.** A named stream of records: `shop.app.clickstream`,
`shop.cdc.shop.orders`. Think of it as a table of facts that only ever grows.

**Partition.** A topic is split into partitions. Each partition is an
append-only **log** file on disk, and records get offsets 0, 1, 2, ...

```
shop.app.clickstream (3 partitions)
  p0: [0][1][2][3][4] ...
  p1: [0][1][2] ...
  p2: [0][1][2][3] ...
```

**Ordering boundary.** Kafka guarantees order **within one partition only**.
Records with the same key always go to the same partition (the key is hashed),
so *all events for customer-42 stay in order*. Events for customer-42 and
customer-7 may land in different partitions and have no order relative to
each other. Choosing the key means choosing what must stay in order:
- clickstream: key = `customerId` (one user's session stays in order)
- orders CDC: key = the primary key `order_id` (Debezium does this for you)
- no key: records spread across partitions, with no ordering beyond each partition.

**Broker.** A Kafka server process that stores partitions and serves reads and
writes. **Controller** (in KRaft mode) is the role that holds cluster metadata:
which topics exist, which broker leads which partition. Kafka 4 uses KRaft
only (ZooKeeper is gone). In our lab **one process is both broker and
controller**.

**Replication.** In production, each partition has copies on several brokers
(`replication.factor=3`). One copy is the **leader**; the others are
**followers**. If the leader's broker dies, a follower takes over. Our lab
has **one broker, so replication factor = 1**. If that container dies, Kafka
is down and data on its volume is the only copy. That is fine for learning,
but **not highly available**. We'll call this out again in M10.

**Producer.** A client that writes records. It decides the partition (via the
key) and how many replicas must confirm a write (`acks`). With `acks=all` the
leader waits for all in-sync replicas. With one broker that is just the
leader, but it is the correct habit.

**Consumer.** A client that *pulls* records by repeatedly calling `poll()`.
Reading does **not** delete anything.

**Offset.** A record's position in a partition. A consumer group *commits*
the offset it has processed up to, per partition, into the internal topic
`__consumer_offsets`. After a restart, the group resumes from the committed
offset. If you commit before you finish processing, a crash loses records.
If you commit after, a crash re-processes some records. That second outcome
is **at-least-once** delivery, and it's what this lab uses.

**Consumer group.** Consumers that share a `group.id` split the partitions
between them. Each partition is read by exactly one member of the group.
- 3 partitions, 1 consumer: it reads all 3.
- 3 partitions, 3 consumers: one each (more parallelism).
- 3 partitions, 4 consumers: one sits idle. **Partitions cap parallelism.**

**Different groups are independent.** `email-sender` and `sms-sender` both read
all of `shop.app.notifications`, each with its own offsets. Adding a new group
later doesn't disturb the others, and it can start from the beginning.

**Rebalance.** When a member joins or leaves a group, partitions get reassigned.
We'll watch this happen in M8.

**Retention.** Kafka deletes old data by time or size (`retention.ms`, default 7
days), **not** when it's consumed. **Compaction** (`cleanup.policy=compact`) is
the other mode: it keeps only the latest record per key, like the guide's raw
CDC topics. A record with a **null value** (a *tombstone*) marks a key for
deletion.

### Queue vs log

| | Classic queue (RabbitMQ, SQS) | Kafka log |
|---|---|---|
| After a read | The message is removed or acknowledged away | The record stays until retention removes it |
| Many readers | Compete for messages | Each group reads everything, independently |
| Replay | Usually impossible | Move the offset back and re-read |
| Ordering | Often per queue, weakened by redelivery | Strict per partition |
| Consumer position | Tracked by the broker per message | One number per partition per group |

You can make Kafka *act* like a queue (one group, many members), but the data
underneath is a log. That's why CDC fits Kafka so well: the binlog is a log,
and Kafka is a log.

### Where each idea shows up in the lab

| Concept | Lab example | Milestone |
|---|---|---|
| keyed vs keyless, partitions | `shop.app.clickstream` | M3, M4 |
| commit order, at-least-once | `BasicConsumer` | M4 |
| CDC topic per table, PK as key | `shop.cdc.shop.orders` | M5 |
| tombstones, deletes | deleting a customer | M5, M6 |
| independent groups | `email-sender` / `sms-sender` | M6, M8 |
| replay from offsets | reset the `projector` group | M8 |
| dead-letter topic | `shop.dlq` | M9 |

## 2. Files in this milestone

```
.gitignore                     keeps .env and build output out of git
.env.example                   demo-only settings; copy to .env
Makefile                       `make check`, `make env`, `make help`
scripts/check-tools.sh         verifies Docker, Compose, Dockerised JDK + Maven
docs/milestones/M01-kafka-basics.md   this file
```

**Why build Java in Docker?** You chose not to install a JDK. Every Java
build and run uses the pinned image `maven:3.9.16-eclipse-temurin-21`: Maven
3.9.16 on Temurin JDK 21 (an LTS release). Pinning means everyone gets the
same compiler, and the build can't change underneath you.

## 3. Commands (run from the project root)

```bash
cp .env.example .env
```

```bash
make check
```

## 4. Expected output

```
== Host tools ==
  [ OK ] docker CLI: Docker version 29.x ...
  [ OK ] compose: 5.x ...
  [ OK ] docker engine running: 29.x
  [ OK ] docker memory: ~7 GiB (lab needs ~4 GiB)
  [ OK ] .env present
== Java toolchain (inside Docker) ==
  [ OK ] openjdk version "21.0.x" ...
  [ OK ] Apache Maven 3.9.16 ...

RESULT: all required tools present.
```

## 5. Inspect

```bash
docker images maven
```

You should see the `3.9.16-eclipse-temurin-21` tag. In M4 this image compiles
the app.

## 6. Exercise (answer these in your own words)

1. A topic has 6 partitions and your group has 8 consumers. How many consumers
   are idle? What changes if you use 2 groups of 4?
2. You need every status change for order 1001 processed in order. What key do
   you use? What happens to ordering if you use no key?
3. A consumer commits its offset, then crashes before writing to the database.
   What is lost? Now swap the order. What happens instead?
4. Why does the one-broker lab use replication factor 1, and what breaks if
   that broker's volume is deleted?
5. Kafka "deleted" a record nobody had read yet. Which setting caused it?

## 7. Troubleshooting

| Symptom | Fix |
|---|---|
| `docker engine not reachable` | Start Docker Desktop and wait until it says "running". |
| `'docker compose' not available` | Update Docker Desktop. The lab uses Compose v2 (`docker compose`, not `docker-compose`). |
| `docker memory ~N GiB` warning | Docker Desktop, then Settings, then Resources: set memory to 6 GiB or more. |
| Image pull fails or times out | Check your network or proxy. Then run `docker pull maven:3.9.16-eclipse-temurin-21` directly to see the error. |
| `make: command not found` | Run `xcode-select --install`, or run `bash scripts/check-tools.sh` directly. |
| On Apple Silicon, image errors about the platform | The Maven image is multi-arch, so this shouldn't happen. Paste the exact error. |

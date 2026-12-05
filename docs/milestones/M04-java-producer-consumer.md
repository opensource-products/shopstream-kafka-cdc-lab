# Milestone 4: Java producer and consumer

## 1. Concept

You'll write the same operations you did with the CLI, but in Java, where you
control **when offsets are committed**. That one decision determines whether
a crash loses data or duplicates it.

### Producer: what happens on `send()`

```
send(record) ──► serializer (key, value → bytes) ──► partitioner (murmur2(key) % 3)
             ──► batch for that partition (waits up to linger.ms)
             ──► I/O thread sends to the partition leader ──► broker appends, replies with the offset
             ──► your callback runs: (metadata: partition + offset) or (exception)
```

| Setting | Value | Why |
|---|---|---|
| `key.serializer` / `value.serializer` | `StringSerializer` | Kafka stores bytes. We send JSON strings. |
| `acks` | `all` | The leader confirms only after all in-sync replicas have the record. |
| `enable.idempotence` | `true` | Retries can't create duplicates or reorder records inside the broker. |
| `linger.ms` | `10` | Wait up to 10 ms to fill a batch: fewer, larger requests. |
| `delivery.timeout.ms` | `45000` | Total time allowed for send plus retries. Must be at least `linger.ms` + `request.timeout.ms` (30 s), or the constructor throws. You'd find that out the hard way. |

**Key choice:** `customer-<id>`. One customer's clicks stay in order, and the
load spreads across customers. A bad key would be `type` (only 4 values, so
`PAGE_VIEW` becomes a hot partition), or a random UUID (no ordering at all).

`send()` is **asynchronous**: it returns before the broker has the record.
Errors arrive in the callback, and `flush()` or `close()` waits for every
pending send.

**Producer idempotence ≠ end-to-end exactly-once.** It only removes
duplicates caused by the producer's own network retries. If your app calls
`send()` twice, you get two records.

### Consumer: the poll loop and commits

```
subscribe(topic) ─► loop { records = poll(500ms) ─► process each ─► commit } ─► close()
```

`poll()` isn't just a fetch. It also joins the group, sends heartbeats,
receives partition assignments, runs your rebalance callbacks, and (with
auto-commit) commits offsets in the background. If you don't call `poll()`
within `max.poll.interval.ms` (60 s here), the consumer is kicked out of the
group.

A **committed offset** is the *next* offset to read, so you commit
`record.offset() + 1`.

### Auto-commit vs manual commit

| | `enable.auto.commit=true` | Manual `commitSync(offsets)` |
|---|---|---|
| Who commits | `poll()`, every `auto.commit.interval.ms` | Your code, when you decide |
| What gets committed | Everything poll() has **returned**, processed or not | Exactly what you finished |
| Crash with a buffered or async sink | **Loss**: committed but never written | Duplicates: written but not committed |
| Simple synchronous loop | At-least-once (commits happen on the next poll) | At-least-once |

**The order this lab uses: process → make it durable → commit.** A crash can
only cause re-delivery (duplicates), never loss. Duplicates are handled by
idempotent writes (M6). Loss can't be fixed afterwards.

### Graceful shutdown

Ctrl-C or `docker stop` sends SIGINT/SIGTERM. The JVM shutdown hook calls
`consumer.wakeup()`, the only thread-safe consumer method, so the blocked
`poll()` throws `WakeupException`. The loop then flushes, commits, and calls
`close()`, which leaves the group **immediately**.

A crash (`kill -9`) skips all of that. The group keeps the dead member until
`session.timeout.ms` (45 s) runs out, so a restarted consumer waits that long
for partitions. You'll measure it.

## 2. Files changed

```
app/pom.xml                                  Java 21, kafka-clients 4.3.2, Jackson 2.22.3, SLF4J 2.0.19, Logback 1.6.7, shade → fat jar
app/src/main/resources/logback.xml           our logs INFO; Kafka internals WARN (KAFKA_LOG_LEVEL=INFO to see group joins)
app/src/main/java/lab/shop/Main.java         subcommands: produce-clicks, consume-clicks, check-clicks
app/src/main/java/lab/shop/Command.java
app/src/main/java/lab/shop/config/AppConfig.java   env vars, validated up front (exit 2 on bad config)
app/src/main/java/lab/shop/config/Args.java        --option parser; warns on unknown options
app/src/main/java/lab/shop/clickstream/ClickEvent.java         the event (a record type)
app/src/main/java/lab/shop/clickstream/ClickstreamProducer.java
app/src/main/java/lab/shop/clickstream/ClickstreamConsumer.java   batching sink, auto/manual commit, crash switches
app/src/main/java/lab/shop/clickstream/ProcessedLogCheck.java     evidence: duplicates / missing / pending per partition
scripts/app.sh                               build + run in Docker (Maven cache volume, compose network)
Makefile                                     + make app-build
.gitignore                                   + out/
```

### How the app runs without a local JDK

| Step | Command | What it does |
|---|---|---|
| Build | `make app-build` | `docker run maven:3.9.16-eclipse-temurin-21 mvn package` with `app/` mounted. Dependencies are cached in the volume `shopstream-m2`. Output: `app/target/shopstream-app.jar`. |
| Run | `scripts/app.sh <command> ...` | `docker run --network shopstream_default --init ... java -jar /app.jar <command>`. Uses `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` (INTERNAL listener), and `./out` is mounted at `/out`. |

### What the consumer "processes"

Each record becomes a line in `out/<group>.jsonl`, such as
`{"p":0,"o":5,"key":"customer-1","seq":3}`. Lines are buffered and written in
batches (`--batch-size`, default 10, plus a flush when the topic goes quiet),
with `fsync`. That's a realistic batch sink, and it makes commit mistakes
visible. `check-clicks` then compares that file with the topic and the
group's committed offsets.

## 3. Commands and expected output

The stack must be up (`make ready`), and the topic must exist:

```bash
make clickstream-topic
```

### 3.1 Build

```bash
make app-build
```

The first run takes 1–3 minutes (it downloads Maven dependencies). After
that, about 20 s. On success it prints nothing (Maven runs with `-q`), and
`app/target/shopstream-app.jar` exists (about 24 MB):

```bash
ls -lh app/target/shopstream-app.jar
```

### 3.2 Produce 30 events

```bash
scripts/app.sh produce-clicks --count 30
```

```
INFO  ClickstreamProducer  Producing 30 events to shop.app.clickstream (keyed by customer), bootstrap=kafka:29092
INFO  ClickstreamProducer  sent key=customer-1 seq=5 type=PAGE_VIEW -> partition=0 offset=10
INFO  ClickstreamProducer  sent key=customer-5 seq=7 type=PAGE_VIEW -> partition=0 offset=12
...
INFO  ClickstreamProducer  Done. records per partition: {0=15, 1=7, 2=8}  failures: 0
```

Customers are random, so your counts will differ. Check that customer-1 and
customer-5 always land in partition 0, the same as with the CLI in M3: the
console producer and the Java client hash keys identically. Inside each key,
`seq` goes up with the offset.

### 3.3 Manual commit: clean run

```bash
scripts/app.sh consume-clicks --group m4-manual --idle-exit-ms 3000
```

```
INFO  Consuming shop.app.clickstream as group=m4-manual commit=MANUAL batch=10 maxPoll=50 from=earliest -> /out/m4-manual.jsonl
INFO  partitions ASSIGNED [0, 1, 2] (285 ms after start)
INFO  poll returned 30 records from partitions [0, 1, 2]
INFO  wrote 10 records (batch full) total written=10
INFO  committed next offsets {0=10}
INFO  wrote 10 records (batch full) total written=20
INFO  committed next offsets {0=15, 1=5}
INFO  wrote 10 records (batch full) total written=30
INFO  committed next offsets {1=7, 2=8}
INFO  No records for 3000 ms: exiting (--idle-exit-ms)
INFO  partitions REVOKED [0, 1, 2]: flushing and committing before giving them up
INFO  Closed. received=30 written=30
```

```bash
scripts/app.sh check-clicks --group m4-manual
```

```
part topic[b,e)  committed  written  duplicates  missing  pending
0    [0,15)      15         15       0           0        0
1    [0,7)       7          7        0           0        0
2    [0,8)       8          8        0           0        0
RESULT: no data loss (duplicates, if any, are at-least-once redelivery)
```

How to read it:
- `topic[b,e)` is the offsets that exist (begin inclusive, end exclusive).
- `committed` is the group's next offset to read.
- `missing` is offsets below `committed` that were never written. That's **lost data**.
- `pending` is offsets at or after `committed` that aren't written yet. They're safe: the group will read them.

### 3.4 Manual commit: crash after writing, before committing (duplicates)

```bash
scripts/app.sh consume-clicks --group m4-dup --crash-before-commit 20
```

```
INFO  wrote 10 records (batch full) total written=10
INFO  committed next offsets {0=10}
INFO  wrote 10 records (batch full) total written=20
ERROR CRASH after WRITING 20 records, BEFORE committing their offsets. Halting without closing or committing (like kill -9).
```

Restart it **immediately**:

```bash
scripts/app.sh consume-clicks --group m4-dup --idle-exit-ms 3000
```

```
INFO  partitions ASSIGNED [0, 1, 2] (43764 ms after start)     <- ~45 s: waiting for the dead member's session to expire
INFO  poll returned 5 records from partitions [0]              <- resumes at the committed offset 10 in partition 0
INFO  poll returned 15 records from partitions [1, 2]
...
```

```bash
scripts/app.sh check-clicks --group m4-dup
```

```
part topic[b,e)  committed  written  duplicates  missing  pending
0    [0,15)      15         15       5           0        0
1    [0,7)       7          7        5           0        0
2    [0,8)       8          8        0           0        0
RESULT: no data loss (duplicates, if any, are at-least-once redelivery)
```

Batch 2 was written but its offsets were never committed, so it was
delivered again: **10 duplicates, 0 lost**. That's at-least-once delivery.

### 3.5 Auto-commit with a buffered sink (data loss)

Small polls, slow processing and a fast auto-commit make the race easy to
reproduce:

```bash
scripts/app.sh consume-clicks --group m4-auto --commit auto --max-poll 5 --batch-size 10 \
  --delay-ms 300 --auto-commit-ms 500 --crash-after-received 17
```

```
INFO  poll returned 5 records from partitions [0]
INFO  poll returned 5 records from partitions [0]
INFO  wrote 10 records (batch full) total written=10
INFO  poll returned 5 records from partitions [0]     <- offsets 10-14 now in the buffer
INFO  poll returned 5 records from partitions [1]     <- THIS poll auto-committed p0=15
ERROR CRASH after receiving record #17 (p1@1); 7 records buffered but NOT written. ...
```

```bash
scripts/app.sh check-clicks --group m4-auto
```

```
0    [0,15)      15         10       0           5 [10, 11, 12, 13, 14] 0
RESULT: DATA LOSS: 5 committed offsets were never written
```

Restart it, wait about 45 s, then check again:

```bash
scripts/app.sh consume-clicks --group m4-auto --commit auto --idle-exit-ms 3000
```

```bash
scripts/app.sh check-clicks --group m4-auto
```

Partitions 1 and 2 recover, because their records were pending. **Partition 0
offsets 10–14 never come back**: the committed offset says they were done.
The exact offsets depend on how many records landed in each partition.

### 3.6 Graceful shutdown

```bash
scripts/app.sh consume-clicks --group m4-graceful --batch-size 100
```

Wait for `committed`, then press **Ctrl-C**:

```
INFO  Shutdown requested: waking the poll loop
INFO  partitions REVOKED [0, 1, 2]: flushing and committing before giving them up
INFO  Closed. received=30 written=30
```

Run it again: `partitions ASSIGNED` appears within about 0.3 s, not 45 s,
because a clean `close()` leaves the group immediately.

## 4. Inspect

```bash
scripts/kafka.sh consumer-groups --describe --group m4-dup
```

The committed offsets should match the `committed` column from
`check-clicks`.

```bash
head -3 out/m4-dup.jsonl
```

This shows the raw "processed" lines.

To see the Kafka client's own logs (group joins, assignments, commits), run
with `KAFKA_LOG_LEVEL=INFO`:

```bash
KAFKA_LOG_LEVEL=INFO scripts/app.sh consume-clicks --group m4-verbose --idle-exit-ms 3000
```

In Kafka UI, under Consumers, you'll see each `m4-*` group with its
per-partition offsets and lag.

## 5. Exercise

1. Run `scripts/app.sh produce-clicks --count 30 --no-key`, then consume with a new group. Does any customer's `seq` still read in order? Why not?
2. Run the 3.4 crash again, but restart only after 60 s. Does `partitions ASSIGNED` come faster? Which setting decides this?
3. In 3.5, change only `--commit auto` to `--commit manual` (keep `--crash-after-received 17`). Predict `check-clicks`, then run it.
4. Why is `consumer.wakeup()` used for shutdown, rather than closing the consumer from the shutdown hook?
5. The producer has `enable.idempotence=true`, yet 3.4 produced duplicates. Explain why both statements are true.

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `No app/target/shopstream-app.jar yet` | Run `make app-build` first. |
| Build error resolving a dependency | Check your network, then rerun. The cache volume `shopstream-m2` keeps what's already downloaded. To reset it: `docker volume rm shopstream-m2`. |
| `network shopstream_default not found` | The stack is down. Run `make up`. |
| `UNKNOWN_TOPIC_OR_PARTITION` warnings, then timeout | The topic is missing (auto-create is off). Run `make clickstream-topic`. |
| `CONFIG ERROR: ...` and exit code 2 | Fix the named environment variable. All problems are listed together. |
| `WARNING: unknown options ignored: [...]` | A typo in a `--option` name. |
| Restarted consumer sits for about 45 s before `ASSIGNED` | Expected after a crash: `session.timeout.ms`. |
| Consumer reads nothing | The group already committed to the end. Use a new `--group`, or reset offsets (M3 §3.6). With `--from latest`, a new group only sees new records. |
| `ConfigException: delivery.timeout.ms should be ...` | Kafka validates related settings when the client starts. Read the message. It names the rule. |
| Ctrl-C does nothing | Run from a real terminal (so it has a TTY). `scripts/app.sh` uses `--init` to forward signals. |

# Milestone 9: failures, retries, dead letters, and the limits of "exactly once"

## 1. Concept

### Three kinds of failure, three different responses

A consumer that treats every exception the same way is wrong in one of two
directions. Either it **retries a bad record forever**, blocking its
partition (a "poison pill"), or it **gives up on a good record** because the
database blinked, losing data. So the first job is to decide what a failure
*means*:

| Kind | Example | What the lab does | Why |
|---|---|---|---|
| **Poison** (the record is bad) | not JSON; a required column is missing; a notification for a customer with no contact | Publish it unchanged to **`shop.dlq`** (with `dlq.*` headers saying where it came from and why), **commit past it**, keep going | Retrying can't help. One bad record must not stop the partition. |
| **Transient** (the world is briefly bad) | MySQL restarting; a connection refused; a Kafka `RetriableException` | **Retry the same record** with exponential backoff (1, 2, 4, 8, 15 s…) and a reconnect, up to `--retry-budget-sec` (60 s). If the budget runs out, **exit without committing.** | The record is fine, so dead-lettering it would lose good data. Never dead-letter infrastructure failures. |
| **Fatal** (a bug or unknown error) | a SQL syntax error, an NPE | Exit without committing | Needs a human. On restart the record is delivered again. |

The classification is [`Failures.classify`](../../app/src/main/java/lab/shop/kafka/Failures.java), unit-tested and mutation-tested. Every service gets the same policy because it lives in one place, [`PollLoop`](../../app/src/main/java/lab/shop/kafka/PollLoop.java).

**The retry budget must stay below `max.poll.interval.ms`.** While a record is
being retried, the consumer doesn't call `poll()`. If it's silent for too
long, the group removes it (M8, Experiment 3). `PollLoop` sets
`max.poll.interval.ms = budget + 60 s`.

### What a dead letter looks like

The key and value are kept **byte for byte**, plus these headers:

```
dlq.group      projector                  which consumer group gave up on it
dlq.topic      shop.cdc.shop.orders       where it came from
dlq.partition  0
dlq.offset     1
dlq.reason     unparseable CDC record: value is not JSON
dlq.error      lab.shop.kafka.PoisonRecordException
dlq.failed-at  2026-12-05T17:55:01Z
```

There's one DLQ topic for all services, and `dlq.group` says whose it is.
Each group decides for itself: the same bad record is dead-lettered once by
the projector and once by the notifier.

### Replay, and why it needs a stale-event guard

Once the cause is fixed (a bug fixed, a missing contact now present),
`<service> --replay-dlq` runs that group's dead letters back through **the
same handler**. Replay progress is stored under the group
`<group>-dlq-replay`, so each dead letter is replayed only once. A record
that is *still* poison stops the replay (exit 3) unless you deliberately add
`--skip-poison`. Skipped records stay in `shop.dlq` for audit.

**Danger:** by the time you replay, *newer* changes to the same row have
already been applied. Replaying an old `CANCELLED` after the order was
re-opened as `PLACED` would cancel a live order. So the projector now stores
each row's **source version** (binlog file, position and row, e.g.
`mysql-bin.000008:000000003914:000000`) and ignores any event older than what
it already has (`STALE ..., ignored`).

### Where "exactly once" ends

| Layer | What happens on failure | Guarantee here |
|---|---|---|
| MySQL → Debezium → Kafka | Connect saves its source offset every 60 s. A hard kill re-sends everything after the last save (**seen in Experiment 5**). | **At-least-once**: duplicates in the CDC topic |
| Kafka → our consumers | We commit after durable processing, so a crash causes re-delivery. | **At-least-once** |
| Consumer → MySQL sink | A `processed_events` row is written in the same transaction as the effect, plus the stale guard. | **Effectively once** for the read model |
| Consumer → email/SMS | `notifications_sent` is inserted, then the message is "sent". A crash between the two can lose one send; the opposite order could double-send. | **At-most-once per notification id**. Real providers need an idempotency key. |
| Kafka → Kafka | Kafka transactions (`transactional.id`, `sendOffsetsToTransaction`, `isolation.level=read_committed`) make consume-transform-produce atomic. | **Exactly once, but only inside Kafka.** Not used in this lab. |

"Exactly once" is a property of an **end-to-end design**, not a Kafka
setting. As soon as a side effect leaves Kafka (a database, an email, an
HTTP call), you get at-least-once delivery plus **idempotent effects**, which
is what this lab builds.

## 2. Files changed

```
app/src/main/java/lab/shop/kafka/Failures.java            POISON / TRANSIENT / FATAL + backoff
app/src/main/java/lab/shop/kafka/PoisonRecordException.java
app/src/main/java/lab/shop/kafka/DeadLetters.java         publish to shop.dlq with dlq.* headers
app/src/main/java/lab/shop/kafka/PollLoop.java            per-record failure policy, retry budget, recover()
app/src/main/java/lab/shop/kafka/DlqReplayer.java         --replay-dlq [--skip-poison]
app/src/main/java/lab/shop/kafka/DlqList.java             `dlq-list [--group g]`
app/src/main/java/lab/shop/cdc/ChangeEvent.java           + sourceVersion() (sortable binlog position)
app/src/main/java/lab/shop/projector/OrderProjector.java  poison instead of silent skip; stale guard; lazy connect +
                                                          reconnect; --reject-status (simulated bug); --replay-dlq
app/src/main/java/lab/shop/notify/NotificationService.java  invalid CDC -> poison; --replay-dlq
app/src/main/java/lab/shop/notify/NotificationSender.java   unreadable / missing contact -> poison; reconnect; --replay-dlq
app/src/main/java/lab/shop/sink/Sink.java                 + source_version columns (added if missing)
docker/mysql/init/04-sink-schema.sql                      + source_version (fresh stacks)
app/src/test/java/lab/shop/kafka/FailuresTest.java, DeadLettersTest.java, + sourceVersion test
scripts/inject-bad-record.sh                              put a malformed record on a topic
scripts/cdc-peek.sh                                       shows NOT-JSON records instead of crashing
scripts/e2e-test.sh                                       + step 10 (poison → DLQ → keep going → replay)
scripts/lab-reset.sh, Makefile                            dlq-topic, dlq-list; reset covers shop.dlq and m9-* groups
```

## 3. Experiments (commands and real output)

Setup, once:

```bash
make app-build
```

```bash
make lab-reset
```

```bash
make connector
```

```bash
make notifications-topic batch-topic dlq-topic
```

```bash
scripts/app.sh project --idle-exit-ms 3000
```

### 3.1 A poison record: dead-lettered, processing continues

```bash
scripts/inject-bad-record.sh orders
```

```bash
make db-insert
```

```bash
scripts/app.sh project --idle-exit-ms 3000
```

```bash
scripts/app.sh notify --idle-exit-ms 3000
```

```bash
make dlq-list
```

```
[projector] shop.cdc.shop.orders p0@1 POISON -> dead-lettered to shop.dlq: unparseable CDC record: value is not JSON
orders p0@2 c -> order 1005 PLACED; customer 6 summary{orders=1, ltv=338.99}          <- the next record is fine
[projector] idle for 3000 ms: exiting. applied=2 ... deadLettered=1
[notifier]  shop.cdc.shop.orders p0@1 POISON -> dead-lettered to shop.dlq: ...
[notifier]  orders p0@2 c -> ORDER_PLACED for order 1005 customer 6

dlq        group          source                               reason
p0@0       projector      shop.cdc.shop.orders p0@1            unparseable CDC record: value is not JSON
p0@1       notifier       shop.cdc.shop.orders p0@1            unparseable CDC record: value is not JSON
```

`scripts/cdc-peek.sh orders` now shows the record as `NOT-JSON` instead of
crashing. The inspection tool had the same poison-record problem.

### 3.2 The sink database goes down: retry, reconnect, nothing lost

With the projector stopped, queue some changes, stop MySQL, then start the
projector:

```bash
make db-update
```

```bash
docker stop shop-mysql
```

```bash
scripts/app.sh project --idle-exit-ms 4000
```

About 12 s later, in a second terminal:

```bash
docker start shop-mysql
```

```
TRANSIENT failure (attempt 1): UnknownHostException: mysql: Name or service not known. Retrying in 1000 ms
TRANSIENT failure (attempt 2): UnknownHostException: mysql. Retrying in 2000 ms
TRANSIENT failure (attempt 3): ... Retrying in 4000 ms
TRANSIENT failure (attempt 4): ... Retrying in 8000 ms
OrderProjector  connected to the sink database
orders p0@3 u -> order 1005 PLACED->PAID; ...
shop.cdc.shop.orders p0@3 succeeded on attempt 5 after 15502 ms
orders p0@4 u -> order 1005 PAID->SHIPPED; ...
```

Nothing was dead-lettered, and both updates were applied **in order**. The
projector can start with MySQL down because it connects lazily: the first
`handle()` connects, and that failure is retried like any other.

**Debezium** survives too: it reconnects to the binlog by itself.
`scripts/connector.sh status` shows RUNNING/RUNNING, and new changes keep
streaming.

**Try the budget:** run with `--retry-budget-sec 10` and leave MySQL down
for 30 s. It logs `retry budget exhausted`, then `FAILED, offsets ... NOT
committed`, and exits 1. Start MySQL and run the projector again: the same
records are delivered again and applied.

### 3.3 A bug, a fix, a replay, and the stale-event guard

Order 1005 is cancelled, then re-opened. A projector with a simulated bug
can't handle `CANCELLED`:

```bash
scripts/db.sh -e "UPDATE orders SET status='CANCELLED' WHERE id=1005; UPDATE orders SET status='PLACED' WHERE id=1005;"
```

```bash
scripts/app.sh project --reject-status CANCELLED --idle-exit-ms 3000
```

```
orders p0@5 u -> order 1005 SHIPPED->DELIVERED
POISON -> dead-lettered to shop.dlq: simulated bug: projector can't handle status CANCELLED (--reject-status) for order 1005
orders p0@7 u -> order 1005 CANCELLED->PLACED          <- the NEWER change is applied
```

"Deploy the fix" (run without `--reject-status`) and replay:

```bash
scripts/app.sh project --replay-dlq
```

```
dlq@0 = shop.cdc.shop.orders p0@1 is STILL poison: unparseable CDC record: value is not JSON.
Fix the cause and replay again (or skip unfixable records deliberately with --skip-poison).
```

The not-JSON record from 3.1 can never be fixed. The replay refuses to skip
it silently and exits 3. Skip it deliberately:

```bash
scripts/app.sh project --replay-dlq --skip-poison
```

```
dlq@0 = ... p0@1 still poison, SKIPPED (--skip-poison; kept in shop.dlq for audit)
orders p0@6 u -> STALE CANCELLED for order 1005 (a newer change is already applied), ignored
replayed dead letter dlq@2 = shop.cdc.shop.orders p0@6 (was: simulated bug ...)
DLQ replay done: replayed=1 skippedPoison=1 (other groups' dead letters ignored=1)
```

```bash
DB=sink scripts/db.sh -e "SELECT order_id, status, source_version FROM order_state WHERE order_id=1005"
```

That returns `PLACED`, with `source_version = mysql-bin.000008:...`.
**Without the guard, the replay would have cancelled a live order.**

### 3.4 A dead letter that becomes fixable: replay delivers it

A new customer and an order in one transaction. The email sender runs before
the projector has stored the contact:

```bash
scripts/db.sh -e "START TRANSACTION; INSERT INTO customers (id,email,full_name,phone,password_hash) VALUES (7,'gita@example.com','Gita Rao','+15550000007','demo-hash-7'); INSERT INTO orders (id,customer_id,status,total_amount) VALUES (1007,7,'PLACED',42.00); COMMIT;"
```

```bash
scripts/app.sh notify --idle-exit-ms 3000
```

```bash
scripts/app.sh send --channel email --contact-wait-sec 0 --idle-exit-ms 3000
```

```bash
scripts/app.sh project --idle-exit-ms 3000
```

```bash
scripts/app.sh send --channel email --replay-dlq
```

```
[email-sender] notifications p1@6 POISON -> dead-lettered: no contact for customer 7 after waiting 0 s (ORDER_PLACED order 1007)
customers p1@3 c -> contact 7 upserted
NotificationSender  notifications p1@6 SEND EMAIL to gita@example.com: ORDER_PLACED (order 1007, 42.00 USD)
DLQ replay done: replayed=1 skippedPoison=0 (other groups' dead letters ignored=3)
```

A second `--replay-dlq` prints `replayed=0`, because progress is remembered.
In production you'd use a **retry topic with a delay** (retry after 1 min,
then 10 min) for "not yet" cases like this, and keep the DLQ for records
that need a human.

### 3.5 Debezium is at-least-once: a hard kill re-sends changes

```bash
scripts/db.sh -e "UPDATE customers SET phone='+15550000077' WHERE id=7"
```

```bash
docker kill shop-connect
```

Run the kill within a few seconds, before the 60 s offset save. Then:

```bash
docker start shop-connect
```

```bash
scripts/connector.sh status
```

```bash
scripts/app.sh project --idle-exit-ms 3000
```

```
customers topic: before kill 9, after restart 11
customers p1@4 c DUPLICATE shop.cdc/mysql-bin.000008:9591:0, skipped
customers p1@5 u -> contact 7 upserted (phone=+15550000077)
customers p1@7 u DUPLICATE shop.cdc/mysql-bin.000008:18323:0, skipped
```

The same MySQL change now sits in Kafka **twice, at different offsets**.
That's why the dedupe id is the **binlog position**, not the Kafka offset.

### 3.6 The broker goes down

**A consumer during the outage:**

```bash
scripts/app.sh project
```

Leave it running. Then:

```bash
docker stop shop-kafka
```

Wait about 10 s:

```bash
docker start shop-kafka
```

It logs `Connection to node 1 ... could not be established` warnings,
**doesn't crash**, and processes the next change as soon as Kafka is back.

**A new producer while Kafka is stopped** fails in about 1 s:

```
Couldn't resolve server kafka:29092 from bootstrap.servers as DNS resolution failed for kafka
KafkaException: Failed to construct kafka producer ... No resolvable bootstrap urls
```

(Docker removes a stopped container's DNS name.)

**A running producer when the broker disappears:** run
`scripts/app.sh produce-clicks --count 4 --delay-ms 1000`, then stop Kafka
after 2 s:

```
sent key=customer-2 seq=1 ... offset=206                 <- before the outage: acknowledged
FAILED key=customer-3 seq=2: TimeoutException: Topic shop.app.clickstream not present in metadata after 60000 ms.
FAILED ... (one per remaining record, 60 s apart)
```

**Lesson:** `send()` is asynchronous **only while the producer has
metadata**. Without it, `send()` **blocks the caller** for up to
`max.block.ms` (60 s) and then fails. Every failure arrives in the callback,
so nothing is lost silently, but a 15-record loop would take 15 minutes.
Size `max.block.ms`, `delivery.timeout.ms` and your callers' timeouts
together.

Restart Kafka afterwards and check:

```bash
docker start shop-kafka
```

```bash
make ready
```

## 4. Inspect

| What | How |
|---|---|
| Dead letters | `make dlq-list`, or `make dlq-list G=projector` |
| The raw dead letter with headers | `scripts/kafka.sh console-consumer --topic shop.dlq --from-beginning --timeout-ms 3000 --formatter-property print.headers=true --formatter-property print.key=true` |
| Replay progress | `scripts/kafka.sh consumer-groups --describe --group projector-dlq-replay` |
| Source versions | `DB=sink scripts/db.sh -e "SELECT order_id, status, source_version FROM order_state"` |
| Retries in logs | `grep -E "TRANSIENT\|succeeded on attempt\|budget exhausted"` in the service output |
| The CI check of all this | `make e2e`, step 10 |

## 5. Exercise

1. Why must a transient failure **never** go to the DLQ? Describe the data loss in 3.2 if the projector had dead-lettered the PAID update.
2. What would happen in 3.3 if `sourceVersion()` compared positions as plain numbers without the file name, and MySQL rotated to `mysql-bin.000009`?
3. In 3.4, design a retry topic `shop.app.notifications.retry-1m`: who writes it, who reads it, how does the reader wait a minute, and when does a record finally go to `shop.dlq`?
4. After 3.5, the CDC topic holds two copies of the phone change. When compaction runs, how many remain, and why is that harmless?
5. Your manager asks for "exactly-once email". Explain what you can guarantee, and what you'd ask the email provider for.

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `UNKNOWN_TOPIC_OR_PARTITION ... shop.dlq`, or a service fails on its first poison record | Run `make dlq-topic`. |
| `--replay-dlq` exits 3 | A dead letter is still poison. Fix the cause, or skip unfixable ones deliberately with `--skip-poison`. |
| Replay says `replayed=0` | Already replayed. Progress is stored in group `<group>-dlq-replay`. To replay again: `scripts/kafka.sh consumer-groups --delete --group projector-dlq-replay`. |
| A service exits with `retry budget exhausted` | The outage outlasted `--retry-budget-sec`. Nothing was committed, so fix the dependency and restart. |
| `STALE ... ignored` during normal processing | Expected after an offset reset or a replay. Unexpected otherwise: check that two different sources aren't writing the same rows. |
| Debezium task `FAILED` after a MySQL outage | Run `scripts/connector.sh restart`. If the binlog was purged while it was down: `scripts/connector.sh reset`, then `make connector`. |
| A producer hangs for minutes with Kafka down | `send()` is blocking on `max.block.ms` (see 3.6). Restart Kafka, or stop the producer. |

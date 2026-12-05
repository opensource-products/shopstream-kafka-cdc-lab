# Milestone 6: consume CDC in Java (projector, notifications, two consumer groups)

## 1. Concept

### A CDC event is not a business event

`shop.cdc.shop.orders` tells you **"a row in `orders` changed, here is
before/after"**. Downstream teams usually want **"order 1005 was shipped"**.
The gap is real:

| CDC event | Business (domain) event |
|---|---|
| Shape = the table, changes on every `ALTER TABLE` | Shape designed for consumers, versioned on purpose |
| `op=u` fires for any column change (a typo fix, a total recalculation) | Only meaningful transitions (`PAID → SHIPPED`) |
| A snapshot re-emits every existing row (`op=r`) | Something actually happened |
| One transaction → several events on several topics | One fact |
| Exposes internal columns and IDs | Exposes what you choose |

In this lab, the **notifier** does the translation: CDC in, `Notification`
domain events out to `shop.app.notifications`. That's a business rule, so it
lives in code, with tests.

### What this milestone builds

```
shop.cdc.shop.orders ─┬─► [projector]  group=projector ──► sink.order_state, sink.customer_order_summary
shop.cdc.shop.customers┘                                ──► sink.customer_contacts
shop.cdc.shop.orders ───► [notifier]   group=notifier  ──► shop.app.notifications (domain events, key=customer)
                                                                  │
                              ┌───────────────────────────────────┴───────────────────────┐
                              ▼                                                           ▼
                   [send --channel email]  group=email-sender          [send --channel sms]  group=sms-sender
                   every notification type                             only SHIPPED / DELIVERED
                              └────────────── sink.notifications_sent (dedupe) ───────────┘
```

**Two consumer groups on one topic = two independent subscriptions.** Both
`email-sender` and `sms-sender` receive *every* notification and keep
*their own* offsets. Stop the SMS sender for an hour, and email keeps going.
Restart SMS, and it catches up from its own position.

### Parsing safely

`DebeziumEnvelopeParser` turns every record into exactly one of three
results (a sealed type, so the compiler makes each consumer handle all three):

| Result | When | Typical handling |
|---|---|---|
| `Change(ChangeEvent)` | `op` c / r / u / d with the required row image | Apply it |
| `Tombstone(key)` | Value is `null` (or a wrapped null payload) | Nothing: the `d` event already did the work |
| `Invalid(reason)` | Not JSON, no `op`, unknown op, TRUNCATE, `c` without `after`, `d` without `before`, no `source` | Log and skip (M9: dead-letter topic) |

The parser **never throws**. It accepts JSON with or without the
`schema`/`payload` wrapper, and it ignores fields it doesn't know (new
columns, new `source` fields).

`Rows` reads column values tolerantly: decimals as a string *or* a number,
booleans as `1/0` *or* `true/false`. A **required** column that's missing
throws `MissingColumnException`, so a renamed column is flagged instead of
quietly turning into `0` or `null`.

### Idempotency: why, and how

Everything here is **at-least-once**. Records come again after a crash, a
rebalance, an offset reset, or Debezium re-sending after a hard kill. So
every effect must be safe to repeat.

| Service | Technique |
|---|---|
| Projector | **Dedupe table in the same DB transaction:** `INSERT IGNORE INTO processed_events(group, event_id)`, then apply, then COMMIT. If the id already exists, roll back and skip. The marker and the effect can't disagree. Summaries are **recomputed** from `order_state` (not `count = count + 1`), so even the effect is repeatable. |
| Notifier | `notificationId = <source event id>#<type>`, deterministic. A replay re-publishes the **same id**. |
| Senders | `INSERT IGNORE INTO notifications_sent(notificationId:CHANNEL)` before "sending". 0 rows inserted = already sent. |

**The `event_id`** comes from the source position, not from Kafka:
- Streamed changes: `shop.cdc/mysql-bin.000007:13138:0`, meaning binlog file, the rows event's position, and the row index. The same MySQL change always gets the same id, even if Debezium re-sends it into a *new* Kafka offset.
- Snapshot rows all share one binlog position, so the id adds the table and key: `.../snapshot/orders/{"id":1001}`.

### Processing and commit order (`PollLoop`)

```
poll → for each record: handle()  (DB transaction committed / record produced)
     → beforeCommit()             (notifier: producer.flush() = broker acks received)
     → consumer.commitSync()
```

If anything throws (MySQL down, broker gone), the offsets for that batch are
**not** committed and the process exits with code 1. The next run
re-delivers the batch, and the dedupe absorbs whatever had already been
applied.

### Cross-topic ordering

Customer 6 and order 1005 are inserted in **one transaction**, but they land
on **different topics**. Kafka gives no ordering across topics. The sender
might read `ORDER_PLACED` before the projector has stored Farah's contact
details, so it waits up to `--contact-wait-sec` (5 s) for the contact row.
A real system would use a retry topic (M9).

### Schema evolution

| Change in MySQL | What happens here | Why |
|---|---|---|
| `ADD COLUMN gift_note` (nullable) | Everything keeps working | Additive. The parser and `Rows` ignore unknown fields. |
| `RENAME COLUMN total_amount TO amount` | Projector: `INVALID row, skipped: required column 'total_amount' missing` | Breaking. The consumer refuses to guess. |
| New ENUM value | Projector stores it. The notifier emits `ORDER_<NEW>`. | Strings flow through. Senders need to know the template. |
| `DROP TABLE` / TRUNCATE | TRUNCATE gives `op=t`, which is `Invalid` here | No row data to apply. |

A skipped event leaves the read model **out of step with the source**. In
our test, order 1005 stayed `DELIVERED` in the sink after it became
`CANCELLED` in MySQL. That's why skipping isn't enough on its own: M9 parks
such records in a dead-letter topic so they can be fixed and replayed. In
production, a **schema registry** with compatibility rules catches breaking
changes before they ship (M10).

## 2. Files changed

```
app/pom.xml                                       + mysql-connector-j 26.7.0 (JDBC driver for the sink)
app/src/main/java/lab/shop/cdc/Op.java            c r u d t m
app/src/main/java/lab/shop/cdc/ChangeEvent.java   parsed change + SourceInfo + stable eventId
app/src/main/java/lab/shop/cdc/ParseResult.java   sealed: Change | Tombstone | Invalid
app/src/main/java/lab/shop/cdc/DebeziumEnvelopeParser.java
app/src/main/java/lab/shop/cdc/Rows.java          tolerant typed column access
app/src/main/java/lab/shop/cdc/CdcPrinter.java    `cdc-print`: parse every CDC topic, read-only
app/src/main/java/lab/shop/kafka/PollLoop.java    shared loop: handle → beforeCommit → commitSync, graceful shutdown, one-shot
app/src/main/java/lab/shop/sink/Sink.java         JDBC connection + creates customer_contacts if missing
app/src/main/java/lab/shop/projector/OrderProjector.java       `project`
app/src/main/java/lab/shop/notify/Notification.java            the domain event
app/src/main/java/lab/shop/notify/NotificationService.java     `notify`
app/src/main/java/lab/shop/notify/NotificationSender.java      `send --channel email|sms`
app/src/main/java/lab/shop/config/AppConfig.java   + SINK_JDBC_URL / SINK_USER / SINK_PASSWORD
app/src/test/java/lab/shop/cdc/DebeziumEnvelopeParserTest.java  9 tests from real M5 payloads + edge cases
app/src/test/java/lab/shop/cdc/RowsTest.java                    3 tests
app/src/test/java/lab/shop/notify/NotificationRulesTest.java    CDC → business event rules
docker/mysql/init/04-sink-schema.sql              + customer_contacts (fresh stacks)
scripts/app.sh                                    passes sink settings (password by env name, not argv)
scripts/db.sh                                     DB=sink to query the sink database
Makefile                                          notifications-topic, sink-show, sink-reset
```

## 3. Commands and expected output

Prerequisites: the stack is ready, and you're starting from the M5 state
(snapshot taken). For a clean start:

```bash
scripts/connector.sh reset
```

```bash
make connector
```

```bash
make sink-reset
```

### 3.1 Build (runs 13 unit tests)

```bash
make app-build
```

It prints nothing on success. Test reports are in
`app/target/surefire-reports/`. A failing test stops the build and shows
which assertion failed.

### 3.2 Parse every CDC record

```bash
scripts/app.sh cdc-print
```

```
order_items  p1@0   READ key={"id":5} lag=153ms id=shop.cdc/mysql-bin.000007:6234/snapshot/order_items/{"id":5}
products     p0@0   READ key={"id":1} lag=145ms id=shop.cdc/mysql-bin.000007:6234/snapshot/products/{"id":1}
...
[cdc-print-...] idle for 3000 ms: exiting. changes=23 tombstones=0 invalid=0
```

23 = 5 customers + 6 products + 4 orders + 6 items + 2 invoices. The printer
uses a throwaway group that never commits. You can delete leftover
`cdc-print-*` groups with `scripts/kafka.sh consumer-groups --delete --group <name>`.

### 3.3 Project the snapshot (one-shot)

```bash
scripts/app.sh project --idle-exit-ms 3000
```

```
customers p2@0 r(snapshot) -> contact 1 upserted (phone=+15550000001)
...
orders p0@0 r(snapshot) -> order 1004 DELIVERED; customer 1 summary{orders=1, ltv=29.50}
orders p2@0 r(snapshot) -> order 1001 PAID; customer 1 summary{orders=2, ltv=148.99}
[projector] batch of 9 done, offsets committed. applied=9 duplicates=0 tombstones=0 invalid=0
[projector] idle for 3000 ms: exiting. ...
```

```bash
make sink-show
```

Customer 1 has 2 orders, lifetime value 148.99. There are 5 contacts, and
`processed_events` shows `projector 9`.

### 3.4 Snapshot rows are not news

```bash
make notifications-topic
```

```bash
scripts/app.sh notify --idle-exit-ms 3000
```

```
orders p0@0 r (snapshot) -> no notification
... (4 times)
[notifier] idle for 3000 ms: exiting. published=0 skipped=4
```

### 3.5 Run the services continuously and change the source

Open **four terminals** in the project root, one service each. These run
until you press Ctrl-C:

```bash
scripts/app.sh project
```

```bash
scripts/app.sh notify
```

```bash
scripts/app.sh send --channel email
```

```bash
scripts/app.sh send --channel sms
```

Then, in a fifth terminal:

```bash
make db-insert
```

```bash
make db-update
```

```bash
make db-delete
```

Expected, per terminal:

```
[project] customers p0@0 c -> contact 6 upserted (phone=+15550000006)
          orders p0@1 c -> order 1005 PLACED; customer 6 summary{orders=1, ltv=338.99}
          orders p0@2 u -> order 1005 PLACED->PAID; ...
          orders p0@3 u -> order 1005 PAID->SHIPPED; ...
          customers p1@3 d -> contact 5 marked deleted
          customers p1@4 tombstone key={"id":5} (nothing to do)
[notify]  orders p0@1 c -> ORDER_PLACED for order 1005 customer 6
          orders p0@2 u -> ORDER_PAID ...
          orders p0@3 u -> ORDER_SHIPPED ...
[email]   notifications p1@0 SEND EMAIL to farah@example.com: ORDER_PLACED (order 1005, 338.99 USD)
          notifications p1@1 SEND EMAIL to farah@example.com: ORDER_PAID ...
          notifications p1@2 SEND EMAIL to farah@example.com: ORDER_SHIPPED ...
[sms]     notifications p1@0 ORDER_PLACED order 1005: not an SMS event
          notifications p1@1 ORDER_PAID order 1005: not an SMS event
          notifications p1@2 SEND SMS to +15550000006: ORDER_SHIPPED ...
```

The deleted `order_items` row doesn't appear in any log: no service
subscribes to that topic.

### 3.6 Two groups, independent offsets

```bash
scripts/kafka.sh consumer-groups --describe --group email-sender
```

```bash
scripts/kafka.sh consumer-groups --describe --group sms-sender
```

Each shows partition 1 at `CURRENT-OFFSET 3, LAG 0`, with its own member id.
Stop the SMS terminal (Ctrl-C), run `make db-update` again, and describe both
groups. `sms-sender` now has `LAG 3` while email is back at 0. Restart SMS:
it catches up from its own offset.

Why 3? The script first sets the status from SHIPPED back to `PLACED`. That's
a status change, so the notifier emits `ORDER_PLACED` again, then
`ORDER_PAID` and `ORDER_SHIPPED`. A naive "status changed → notify" rule
turns an admin correction into a customer email. Real rules allow only legal
transitions (PLACED→PAID→SHIPPED→DELIVERED). That's exactly why a CDC event
needs business logic before it becomes a domain event.

### 3.7 Replay: rewind and prove nothing happens twice

Stop the projector and the email sender with Ctrl-C (a group can only be
reset while it has no members). Then:

```bash
scripts/kafka.sh consumer-groups --group projector --all-topics --reset-offsets --to-earliest --execute
```

```bash
scripts/kafka.sh consumer-groups --group email-sender --all-topics --reset-offsets --to-earliest --execute
```

```bash
scripts/app.sh project --idle-exit-ms 3000
```

```bash
scripts/app.sh send --channel email --idle-exit-ms 3000
```

```
[projector] idle for 3000 ms: exiting. applied=0 duplicates=14 tombstones=1 invalid=0
notifications p1@0 DUPLICATE shop.cdc/mysql-bin.000007:13138:0#ORDER_PLACED:EMAIL already sent, skipped
[email-sender] ... sent=0 duplicates=3 skipped=0
```

Every record was delivered again, and **no effect was applied twice**.

### 3.8 One-shot mode (run after changes, then exit)

Every service accepts `--idle-exit-ms N`: it processes whatever is waiting,
then exits once it's been idle for N ms. That's how you "run the consumer
after the database changes". Note that this is a **quiet period**, not a
completion signal: it can't know whether more changes are coming. M7
replaces it with an explicit signal.

## 4. Inspect

| What | How |
|---|---|
| Read model and sent notifications | `make sink-show` |
| Dedupe markers | `DB=sink scripts/db.sh -e "SELECT * FROM processed_events ORDER BY processed_at DESC LIMIT 5"` |
| Notification events (domain shape, headers) | `scripts/kafka.sh console-consumer --topic shop.app.notifications --from-beginning --max-messages 5 --formatter-property print.key=true --formatter-property print.headers=true` |
| Group lag for all services | `scripts/kafka.sh consumer-groups --describe --all-groups` |
| Kafka UI | Topics → `shop.app.notifications`. Consumers → `projector`, `notifier`, `email-sender`, `sms-sender`. |

## 5. Exercise

1. Compare one record from `shop.cdc.shop.orders` with the `ORDER_SHIPPED` record it produced on `shop.app.notifications`. List three things a downstream team no longer has to know.
2. With all services running, run `scripts/db.sh -e "UPDATE orders SET total_amount=340.00 WHERE id=1005"`. Which services log something, and why is there no notification?
3. Run `scripts/db.sh -e "ALTER TABLE orders ADD COLUMN gift_note VARCHAR(100) NULL"`, then update order 1005's status. Does anything break? Revert with `DROP COLUMN gift_note`.
4. Run `make sink-reset`, reset the `projector` group to earliest, and run `project --idle-exit-ms 3000`. Is the read model identical to before? What property of the CDC topics (M5) makes this rebuild possible?
5. Stop the projector only, then run `make db-insert` with a new customer id (edit a copy of the SQL). Watch the email sender wait for the contact. Then start the projector. What would happen with `--contact-wait-sec 0`?

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `CONFIG ERROR ... SINK_JDBC_URL, SINK_USER and SINK_PASSWORD must be set` | Run through `scripts/app.sh` (it sets them from `.env`). Check that `.env` has `MYSQL_APP_*`. |
| `Access denied for user 'shopapp'` | `.env` changed after MySQL was initialised. Restore the original values, or `make clean` (wipes the data). |
| `Public Key Retrieval is not allowed` | The JDBC connection isn't using TLS. MySQL 8.4 enables TLS by default. Append `?allowPublicKeyRetrieval=true` to `SINK_JDBC_URL` in `scripts/app.sh` (lab only). |
| `UNKNOWN_TOPIC_OR_PARTITION ... shop.app.notifications` | Run `make notifications-topic`. |
| Projector logs `applied=0 duplicates=N` on a fresh read model | `processed_events` still has the old markers. `make sink-reset` empties all sink tables together. |
| `customer_contacts` doesn't exist | It's created when the projector or a sender starts. Fresh stacks also get it from `04-sink-schema.sql`. |
| Sender: `no email for customer 6 (contact not projected yet)` | The projector isn't running, or is behind. Start it. The sender only waits `--contact-wait-sec`. |
| `--reset-offsets` says the group is not inactive | A member is still running. Stop it (Ctrl-C) and wait a few seconds. |
| Notifier says `older than 60 min -> no notification` | Those changes are older than `--max-age-min`. For experiments, raise it with `--max-age-min 100000`. |

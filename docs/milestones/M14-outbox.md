# Milestone 14: the transactional outbox, with events the service owns

Step 4 of the M10 roadmap. In M6, the notifier **derived** business events from
row changes, and it inherited CDC's problems: snapshot rows, admin fixes that
look like business transitions (a status reset to PLACED triggered an
"order placed" email), and event shapes that change whenever a table does.

The **outbox pattern** turns this around. The service that changes the data
**writes the business event itself**, into an `outbox_events` table, in the
**same transaction** as the change. Debezium then publishes those rows.

## 1. Concept

### The dual-write problem

A service that saves to its database *and* publishes to Kafka is doing two
writes to two systems, with no shared transaction:

```
place order:  INSERT order; COMMIT;        <- 1st write (MySQL)
              producer.send(ORDER_PLACED)   <- 2nd write (Kafka)       crash here = order exists, nobody knows
```

Swapping the order doesn't help (then the crash leaves an event for an order
that doesn't exist), and retries can't cover a crash. There's no
"exactly-once across MySQL and Kafka" for one service to rely on.

### The outbox

```
place order:  BEGIN;
                INSERT INTO orders ...;
                INSERT INTO outbox_events (id, aggregate_type='order', aggregate_id=2001, type='ORDER_PLACED', payload={...});
                DELETE FROM outbox_events WHERE id = ...;      -- optional: keep the table empty
              COMMIT;                                       <- ONE write: both or neither

binlog ──► Debezium (shop-mysql-outbox) ──► Outbox Event Router SMT ──► topic shop.events.order
                                             key   = aggregate_id   (one order's events in order)
                                             value = payload        (the event body, as written)
                                             headers: id (event UUID), eventType
```

The *publishing* is now Debezium's job, and it reads the binlog, which is the
database's own commit log. If Connect is down, events wait in the binlog and
are published when it's back. Delivery is **at-least-once**, so consumers
dedupe on the `id` header.

### CDC-derived events (M6) vs outbox events (M14)

| | M6: derived from `orders` CDC | M14: outbox |
|---|---|---|
| Who decides an event happened | a consumer, by guessing from row diffs | the service, at the moment it happens |
| Snapshot / re-snapshot | emits every existing row (`op=r`) to filter out | none (`snapshot.mode=no_data`; the outbox holds no history) |
| Admin fix `SHIPPED → PLACED` | looks like "order placed" (M6's email bug) | no event, unless the code writes one on purpose |
| Event shape | the table's columns; changes with every `ALTER TABLE` | designed for consumers; versioned on purpose |
| Extra context | only what's in that one row | anything the service knows (items, amounts, reasons) |
| Atomic with the state change | yes (the binlog) | yes (the same transaction) |

CDC still matters: the outbox **is** CDC, just pointed at a table designed
for events.

## 2. What this milestone adds

| Piece | What |
|---|---|
| `shop.outbox_events` | `id` (UUID), `aggregate_type`, `aggregate_id`, `type`, `payload` JSON. Fresh stacks get it from `docker/mysql/init/03b-outbox.sql` (named so it runs *before* `04`, whose table the MySQL health check waits for); existing stacks run `scripts/outbox-setup.sh`. |
| `shop-mysql-outbox` connector | `table.include.list=shop.outbox_events`, `snapshot.mode=no_data`, the `EventRouter` SMT (route by `aggregate_type` to `shop.events.${routedByValue}`, key = `aggregate_id`, payload = `payload`, `type` → header `eventType`), String converters, so the value is exactly the JSON payload |
| `place-order` / `ship-order` | The order service: `--mode outbox` (default) or `--mode dual-write`; `--crash before-commit\|after-db-commit`; `--keep-outbox-row` to see rows instead of deleting them |
| `events-print`, `outbox-check` | Show the event stream; check that MySQL orders (id ≥ 2001) and `ORDER_PLACED` events agree (exit 1 if not) |
| `OrderEventsTest`, e2e step 13 (8 assertions) | |

## 3. Experiments (real output)

Setup once (data kept):

```bash
scripts/outbox-setup.sh
```

```bash
make app-build
```

```bash
CONNECTOR=outbox scripts/connector.sh register
```

### 3.1 Order and event in one transaction

```bash
scripts/app.sh place-order --customer 3 --amount 42.00
```

```bash
scripts/app.sh ship-order --order 2001
```

```bash
scripts/app.sh events-print
```

```
order 2001 PLACED: order + ORDER_PLACED event committed in ONE transaction (event 05b81b8f-...)
order 2001 SHIPPED: status + ORDER_SHIPPED event committed in ONE transaction (event e0c8a699-...)

p0@0   key=2001  eventType=ORDER_PLACED   id=05b81b8f-b849-4552-bbbd-8649f42d35db
      {"type":"ORDER_PLACED","amount":"42.00","eventId":"05b81b8f-...","orderId":2001,"currency":"USD","customerId":3,"occurredAt":"2026-12-06T06:01:16.84Z"}
p0@1   key=2001  eventType=ORDER_SHIPPED  id=e0c8a699-3b70-4639-a9a7-bf722cfff040
      {"type":"ORDER_SHIPPED","eventId":"e0c8a699-...","orderId":2001,"occurredAt":"..."}

outbox_events rows: 0      <- deleted in the same transaction; the router ignored the deletes
```

Compare this record with a `shop.cdc.shop.orders` record (M5): there's no
`before`/`after`, no `source` block, and no schema. It's a business fact with
an id, a type and the order's key.

### 3.2 Crash at the dangerous moment: outbox vs dual write

```bash
scripts/app.sh place-order --amount 10.00 --crash before-commit
```

```bash
scripts/app.sh place-order --amount 20.00 --mode dual-write
```

```bash
scripts/app.sh place-order --amount 30.00 --mode dual-write --crash after-db-commit
```

```bash
scripts/app.sh place-order --amount 40.00
```

```bash
scripts/app.sh outbox-check
```

```
CRASH (before-commit): order 2002 and its event are written but NOT committed.    -> neither exists
order 2002 committed to MySQL / ORDER_PLACED published to Kafka directly            -> lucky: no crash
CRASH (after-db-commit): order 2003 is COMMITTED, its event was never published.    -> the dual-write gap
order 2004 PLACED: order + ORDER_PLACED event committed in ONE transaction

orders in MySQL (id >= 2001): [2001, 2002, 2003, 2004]
ORDER_PLACED events in Kafka: [2001, 2002, 2004]
orders with NO event (nobody downstream knows): [2003]
RESULT: INCONSISTENT          (exit 1)
```

### 3.3 The publisher is down: the outbox waits, nothing is lost

```bash
docker stop shop-connect
```

```bash
scripts/app.sh place-order --amount 55.00
```

```bash
docker start shop-connect
```

```
order 2005 PLACED: ... committed in ONE transaction
events in Kafka while Connect is down: 4
Connect back: events now 5         p0@3  key=2005  eventType=ORDER_PLACED
```

With dual write, the same outage is a lost event, or a failed order if you
make the publish mandatory, which ties your service's availability to
Kafka's.

## 4. Inspect

| What | How |
|---|---|
| Domain events | `scripts/app.sh events-print` |
| Do DB and events agree? | `scripts/app.sh outbox-check` (exit 0 / 1) |
| Outbox rows (keep them to look) | `scripts/app.sh place-order --keep-outbox-row`, then `scripts/db.sh -e "SELECT id, type, aggregate_id, payload FROM outbox_events"` |
| The router config | `CONNECTOR=outbox scripts/connector.sh config` |
| Connector state | `CONNECTOR=outbox scripts/connector.sh status` |
| CI coverage | `make e2e`, step 13 |

## 5. Exercise

1. Change the M6 notifier to consume `shop.events.order` instead of `shop.cdc.shop.orders`. Which of its rules (snapshot skip, status-change detection, max age) can you delete, and what replaces its dedupe id?
2. Why does `place-order` delete the outbox row in the same transaction, and why doesn't that delete reach consumers? What would you lose by keeping the rows, and what would you gain?
3. The outbox gives at-least-once delivery. Describe a sequence (Connect hard-kill, M9 §3.5) that publishes the same `ORDER_PLACED` twice, and how a consumer uses the `id` header to absorb it.
4. Two services write `aggregate_type='order'` events. How do you keep their payloads compatible? (Hint: M12.)
5. Where else in this lab would an outbox be better than CDC-derived events? Where is plain CDC the right tool?

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `Table 'shop.outbox_events' doesn't exist` | Run `scripts/outbox-setup.sh` (existing stacks), or `make clean && make up` (fresh). |
| No `shop.events.order` topic | It's created on the first outbox event. Check `CONNECTOR=outbox scripts/connector.sh status`. Dual-write mode needs the topic to exist first: place one outbox order. |
| `events-print` shows nothing after `place-order --crash before-commit` | Correct: nothing was committed, so there's nothing to publish. |
| Old outbox rows got published after re-registering | `snapshot.mode=no_data` skips existing rows only on a fresh connector. Use `--keep-outbox-row` deliberately, or clean the table (`lab-reset` does). |
| `outbox-check` lists ghost events | An event was published for an order that was later rolled back or deleted. That's only possible with dual write that publishes before committing. |

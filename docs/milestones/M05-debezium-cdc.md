# Milestone 5: MySQL binlog → Debezium → Kafka

## 1. Concept

**Change data capture (CDC)** turns every committed row change in a database
into an event. You don't poll tables or add triggers. Debezium reads MySQL's
**binary log (binlog)**: the same ordered, durable change log MySQL replicas
use. To MySQL, Debezium looks like one more replica.

```
 app / scripts ──SQL──► MySQL shop DB ──writes──► binlog (ROW events, GTIDs)
                                                    │  read as a "replica" (server id 184054)
                                                    ▼
                           Kafka Connect worker ── Debezium MySqlConnector (1 task)
                                                    │  one topic per table, key = primary key
                                                    ▼
      shop.cdc.shop.customers / products / orders / order_items / invoices / batch_runs
      shop.cdc.schema-history   (Debezium-internal DDL log)
      _connect_offsets          (where Debezium has read up to)
```

### Snapshot, then streaming

| Phase | When | Events | `source.snapshot` |
|---|---|---|---|
| **Snapshot** | First start with no stored offset (`snapshot.mode=initial`) | One `op=r` ("read") per existing row, taken as a consistent read at a single binlog position | `first`, `true`, `last_in_data_collection`, `last` |
| **Streaming** | Straight after the snapshot, and on every restart | `c` / `u` / `d` per changed row, in binlog order | `false` |

The snapshot exists because the binlog doesn't hold your whole history
(binlogs expire after 7 days in this lab). To give consumers a complete
picture, Debezium first copies the current rows, then streams from the
binlog position recorded at that moment.

### The change event envelope

Every value has the same structure:

```json
{
  "before": { ...row before the change... },     // null for c and r
  "after":  { ...row after the change... },      // null for d
  "op":     "c | u | d | r",
  "source": { "version":"3.6.4.Final", "connector":"mysql", "name":"shop.cdc",
              "db":"shop", "table":"orders", "snapshot":"false",
              "file":"mysql-bin.000007", "pos":620, "row":0,
              "gtid":"7ba7f365-...:34", "server_id":1, "ts_ms":... },
  "ts_ms":  1796471453881,                       // when DEBEZIUM processed it
  "transaction": null
}
```

- `source.ts_ms` is when the change happened in MySQL (second precision for MySQL). The top-level `ts_ms` is when Debezium processed it. The difference is your **capture lag**.
- `source.file`, `pos`, `row` and `gtid` are the exact source position. Together they uniquely identify the change, which you'll use for idempotency in M6.
- The **key** is the primary key, `{"id":1005}`. That's why all changes to order 1005 go to one partition, in order.
- With `schemas.enable=true` (our worker setting), key and value are each wrapped as `{"schema": {...}, "payload": {...}}`. The `schema` part describes every field's type. It's verbose, but it's the full shape. A consumer must handle both the wrapped and unwrapped forms (M6).

### Deletes and tombstones

A `DELETE` produces **two** records with the same key:
1. `op=d`, with `before` set to the old row and `after: null`.
2. A **tombstone**: the same key with a `null` value. On a compacted topic it tells Kafka "drop this key", and after `delete.retention.ms` the tombstone itself goes too.

Consumers must expect `value == null`.

### Offsets, schema history and restarts

- **Source offset** (in `_connect_offsets`) is the binlog file, position, GTID set, and how far into the current transaction Debezium had sent. Connect saves it every 60 s, and on a graceful stop. On restart Debezium finds the offset, **skips the snapshot**, and resumes streaming from there.
- **Schema history** (`shop.cdc.schema-history`) is Debezium's private log of every table definition (DDL). Binlog row events carry only values, not column names, so Debezium needs the table structure as of each event to decode it. It has one partition and infinite retention. Never compact or delete it while the connector exists.
- **Delete vs reset:** deleting the connector does **not** delete its offsets. Re-registering the same name resumes from the old position. A true restart from scratch requires stop, delete offsets, delete the connector, and delete the topics (`scripts/connector.sh reset`).

### CDC topics vs your app's topics

| | `shop.app.clickstream` (M4) | `shop.cdc.shop.orders` (M5) |
|---|---|---|
| Producer | Your Java code | Debezium |
| Shape | Your business event, designed by you | The database row, before and after, plus source metadata |
| Key | `customer-<id>` (your choice) | The table's primary key |
| Retention | Delete after 7 days | **Compacted**: keeps the latest state per key forever |
| Contract | You version it | Changes whenever someone runs `ALTER TABLE` |

## 2. Files changed

```
docker-compose.yml                 connect: EnvVarConfigProvider + MYSQL_DEBEZIUM_* env (secrets out of connector JSON)
connect/shop-mysql-connector.json  the connector config (below)
scripts/connector.sh               register | status | config | offsets | restart | delete | reset
scripts/db.sh                      run SQL in the shop DB as the app user (password via MYSQL_PWD, not argv)
scripts/cdc-peek.sh                one compact line per CDC record (or --raw for the full record)
sql/changes/01-insert.sql          customer 6 + order 1005 + 2 items in ONE transaction (re-runnable)
sql/changes/02-update.sql          1005 PLACED→PAID→SHIPPED, product price toggle, a no-op update
sql/changes/03-delete.sql          delete one order item, delete customer 5 (no orders)
Makefile                           connector, connector-status, db-insert/update/delete, cdc-topics
```

### The connector config, explained

| Setting | Value | Why |
|---|---|---|
| `database.user` / `password` | `${env:MYSQL_DEBEZIUM_...}` | Resolved inside Connect at runtime. The REST API and `_connect_configs` only ever hold the placeholder. |
| `database.server.id` | `184054` | Debezium joins replication as a replica, so it needs an id unique among MySQL's replicas. |
| `topic.prefix` | `shop.cdc` | Topic names become `<prefix>.<db>.<table>`. Also the logical server name in `source.name`. |
| `database.include.list` / `table.include.list` | `shop` / six tables | Capture only what you mean to. `sink` is never captured. |
| `column.exclude.list` | `shop.customers.password_hash` | Sensitive columns never leave the database. |
| `snapshot.mode` | `initial` | Snapshot once, when there's no offset, then stream. |
| `decimal.handling.mode` | `string` | The default `precise` encodes DECIMAL as base64 bytes. `"338.99"` as a string is exact and readable. (`double` would lose precision on money.) |
| `tombstones.on.delete` | `true` | Emit tombstones so compaction can remove deleted keys. |
| `include.schema.changes` | `false` | Don't publish DDL events to a `shop.cdc` topic. Debezium still records DDL in schema history. |
| `schema.history.internal.kafka.*` | `kafka:29092`, `shop.cdc.schema-history` | Where Debezium stores the DDL log. |
| `topic.creation.default.*` | RF 1, 3 partitions, `compact` | Broker auto-create is off, so Connect creates CDC topics through the Admin API with these settings. |

## 3. Commands and expected output

Prerequisite: `make ready` passes. If you pulled this milestone onto a
running stack, recreate Connect once so it picks up the new environment
settings:

```bash
docker compose up -d --wait connect
```

### 3.1 Register the connector

```bash
make connector
```

```
created connector shop-mysql
waiting for RUNNING. ok
{"connector":"RUNNING","task":"RUNNING","worker":"172.22.0.4:8083"}
```

Both the connector **and its task** must be `RUNNING`. A connector can show
RUNNING while its task has FAILED, and the script checks both.

### 3.2 See the snapshot

```bash
make cdc-topics
```

Summed per topic, you should see `customers 5`, `products 6`, `orders 4`,
`order_items 6`, `invoices 2`, and `schema-history 16`. There's no
`batch_runs` topic yet: the table is empty, and a topic is created with its
first event (M7).

```bash
scripts/cdc-peek.sh orders
```

```
p0@0    op=r  key={"id":1004}
    before: null
    after:  {"id":1004,"customer_id":1,"status":"DELIVERED","total_amount":"29.50","currency":"USD",...
    source: snapshot=last_in_data_collection mysql-bin.000007:198 gtid=- table=orders  ts_ms=...
p2@0    op=r  key={"id":1001}
    ...     snapshot=first_in_data_collection mysql-bin.000007:198 ...
```

- Every snapshot event has the **same** binlog position: a consistent read at one point.
- There's no GTID yet, because snapshot rows don't come from a binlog transaction.
- The output is grouped by partition, because the console consumer reads one partition at a time. That isn't the order the events happened in.

To see the full record, schema and all:

```bash
scripts/cdc-peek.sh products --raw 1
```

Confirm the sensitive column is gone. This should print `5 false`:

```bash
scripts/kafka.sh console-consumer --topic shop.cdc.shop.customers --from-beginning --max-messages 5 2>/dev/null \
  | jq -r '.payload.after | has("password_hash")' | sort | uniq -c
```

### 3.3 Insert (`op=c`)

```bash
make db-insert
```

```bash
scripts/cdc-peek.sh orders | grep -A3 1005
```

```bash
scripts/cdc-peek.sh order_items | grep -A3 'op=c'
```

```
p0@1    op=c  key={"id":1005}
    before: null
    after:  {"id":1005,"customer_id":6,"status":"PLACED","total_amount":"338.99",...
    source: snapshot=false mysql-bin.000007:620 gtid=7ba7f365-...:34 table=orders
p0@2    op=c  key={"id":7}   ... gtid=7ba7f365-...:34 table=order_items
p0@3    op=c  key={"id":8}   ... gtid=7ba7f365-...:34 table=order_items
```

**One transaction, same GTID (`:34`), four events across three topics.**
Kafka doesn't deliver them as a unit: a consumer of `orders` can see order
1005 before a consumer of `order_items` sees its lines. Keep that in mind for
M6 and M7.

### 3.4 Update (`op=u`)

```bash
make db-update
```

```bash
scripts/cdc-peek.sh orders | grep -A3 'key={"id":1005}'
```

```
p0@2    op=u  key={"id":1005}
    before: {... "status":"PLACED" ...}
    after:  {... "status":"PAID" ...}
    source: ... gtid=...:35
p0@3    op=u  key={"id":1005}
    before: {... "status":"PAID" ...}
    after:  {... "status":"SHIPPED" ...}
    source: ... gtid=...:36
```

- Both updates are in the **same partition, in order**, because the key is the PK.
- The script's first `SET status='PLACED'` (already PLACED) and its `full_name = full_name` update changed no values, so **no events** were produced. CDC captures changes, not statements.

### 3.5 Delete (`op=d` + tombstone)

```bash
make db-delete
```

```bash
scripts/cdc-peek.sh customers | grep -A3 -E 'op=d|TOMBSTONE'
```

```
p1@3    op=d  key={"id":5}
    before: {"id":5,"email":"elena@example.com","full_name":"Elena Rossi","phone":null,...}
    after:  null
p1@4    TOMBSTONE key={"id":5}
```

### 3.6 Offsets and a restart

```bash
make connector-status
```

```
"offset": {
  "file": "mysql-bin.000007", "pos": 2492,
  "gtids": "7ba7f365-...:1-38",
  "row": 1, "event": 2, ...
}
```

The offset may lag by up to 60 s (`offset.flush.interval.ms`). Now stop
Connect, change data while it's down, and start it again:

```bash
docker stop shop-connect
```

```bash
scripts/db.sh -e "UPDATE orders SET status='DELIVERED' WHERE id=1005; UPDATE products SET stock=stock-1 WHERE id=3;"
```

```bash
docker start shop-connect
```

```bash
make connector-status
```

```bash
scripts/cdc-peek.sh orders | grep -B1 -A2 DELIVERED
```

```bash
docker logs shop-connect 2>&1 | grep -E "previous offset|Snapshot ended"
```

The log shows `A previous offset indicating a completed snapshot has been
found` and `Snapshot ended with SnapshotResult [status=SKIPPED`. Both
changes made while Connect was down arrive as soon as it's running again.
Nothing is lost: the binlog kept them, and the offset said where to resume.

### 3.7 Start over from a clean snapshot (when you need it)

```bash
scripts/connector.sh reset
```

```bash
make connector
```

`reset` stops the connector, deletes its stored offsets, deletes it, and
deletes all `shop.cdc.*` topics. The next `make connector` snapshots again
(`status=COMPLETED`). The database itself isn't changed.

## 4. Inspect

| What | How |
|---|---|
| Connector state, task state, error trace | `scripts/connector.sh status`, or Kafka UI → Kafka Connect → `shop-mysql` |
| Stored config (secrets as placeholders) | `scripts/connector.sh config` |
| Source offset | `scripts/connector.sh offsets` |
| Topics and record counts | `make cdc-topics`, or Kafka UI → Topics |
| Keys, values, headers of a record | `scripts/cdc-peek.sh <table> --raw 3`, or Kafka UI → Topics → Messages |
| Topic config (compaction) | `scripts/kafka.sh topics --describe --topic shop.cdc.shop.orders` |
| Debezium's view of the table DDL | `scripts/kafka.sh console-consumer --topic shop.cdc.schema-history --from-beginning --timeout-ms 4000 \| jq -r .ddl` |
| Capture logs | `make logs s=connect` (look for `snapshot`, `streaming`, `binlog`) |

### Type mappings to notice (they matter in M6)

| MySQL | In the event | Note |
|---|---|---|
| `DECIMAL(12,2)` | `"338.99"` (string) | Because of `decimal.handling.mode=string`. Parse with `BigDecimal`. |
| `BOOLEAN` (= `TINYINT(1)`) | `1` / `0` (int16) | Not `true`/`false`. |
| `TIMESTAMP(3)` | `"2026-12-05T07:43:02.433Z"` | `io.debezium.time.ZonedTimestamp`, in UTC. |
| `ENUM` | `"PAID"` | String. Adding a new enum value is a schema change. |
| `NULL` column | `null` | e.g. `phone` for Ben and Elena. |

## 5. Exercise

1. Run `make db-update` twice. How many `op=u` events does each run add to `orders`, and to `products`? Why doesn't the customers topic change?
2. Run `scripts/db.sh -e "ALTER TABLE products ADD COLUMN color VARCHAR(20) NULL"`, then `UPDATE products SET color='black' WHERE id=2`. Look at the new event and at the last schema-history records. What would an old consumer that doesn't know `color` do?
3. Find the capture lag: for one streamed event, compute `ts_ms - source.ts_ms`.
4. Run `scripts/connector.sh delete`, then `make connector`. Did it snapshot again? Why not? (Then compare with `reset`.)
5. **Transforms, as a separate exercise.** Debezium's `ExtractNewRecordState` single message transform (SMT) flattens the envelope to just the `after` row. Copy the connector JSON to `connect/shop-mysql-flat.json`, then change `topic.prefix` to `shop.flat`, `database.server.id` to `184055`, and `schema.history.internal.kafka.topic` to `shop.flat.schema-history`. Add these lines:
   ```json
   "transforms": "unwrap",
   "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
   "transforms.unwrap.add.fields": "op,source.ts_ms",
   "transforms.unwrap.delete.tombstone.handling.mode": "rewrite"
   ```
   Register it with:
   ```bash
   curl -s -X PUT -H 'Content-Type: application/json' --data @connect/shop-mysql-flat.json localhost:8083/connectors/shop-mysql-flat/config
   ```
   Compare `shop.flat.shop.orders` with `shop.cdc.shop.orders`. What did you lose (hint: `before`), and what did a delete become? Delete it afterwards with `curl -X DELETE localhost:8083/connectors/shop-mysql-flat`. The rest of the lab uses the full envelope.

## 6. Troubleshooting

| Symptom | Check / fix |
|---|---|
| `PUT failed: HTTP 400`, "Connector configuration is invalid" | The response lists each invalid field. A common cause is a typo in a property name. |
| Task `FAILED` with `Access denied` | The Debezium user's password, or the env provider. Run `docker exec shop-connect env \| grep MYSQL_DEBEZIUM` (the variables must exist), and recreate Connect after changing `.env`. |
| `Failed to resolve ... ${env:...}` | Connect was started before the config-provider settings existed. Run `docker compose up -d --wait connect`. |
| Task `FAILED`: `The connector is trying to read binlog starting at ... but this is no longer available` | The binlog expired, or was purged after a `make clean` of MySQL only. Run `scripts/connector.sh reset`, then `make connector`. |
| Task `FAILED`: `A slave with the same server_uuid/server_id ...` | Two connectors share `database.server.id`. Give each a unique id. |
| No new events after a change | Was it a no-op (same values)? Is the table in `table.include.list`? Check the task is RUNNING. Check `make logs s=connect`. |
| Topic for a table missing | It's created on the first event, so an empty table has no topic (`batch_runs`). |
| `make connector` says `updated` and nothing re-snapshots | Expected: offsets exist. Use `scripts/connector.sh reset` for a fresh snapshot. |
| `offsets: []` right after registering | Connect hasn't flushed yet (every 60 s). Wait, or check after a graceful restart. |
| `jq: command not found` | Run `brew install jq`. The scripts use it to format output. |

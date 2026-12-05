# Milestone 3: topics and records with the Kafka CLI

## 1. Concept

Before writing Java, you'll drive Kafka by hand and see the raw facts:
partitions, offsets, keys, headers, and consumer group positions. Every Java
client in M4 does exactly these operations.

**The CLI runs inside the broker container.** `scripts/kafka.sh <tool> <args>`
expands to:

```
docker exec -i shop-kafka /opt/kafka/bin/kafka-<tool>.sh --bootstrap-server kafka:29092 <args>
```

You don't need Kafka installed locally, the tools are exactly the broker's
version, and they use the INTERNAL listener.

**Kafka 4.x renamed some CLI options.** Use `--reader-property` (producer),
`--formatter-property` (consumer) and `--command-config`. The old
`--property` / `--consumer.config` still work but print deprecation warnings.

### How the producer picks a partition

| Record | Partitioner | Effect |
|---|---|---|
| Has a key | `murmur2(key) % partitions` | Same key always goes to the same partition, so that key's records stay in order |
| No key | **Sticky**: fill one batch for one partition, then switch | **Not** round-robin. A small burst lands in a single partition. |
| Explicit partition | The one you give | Bypasses both (rarely what you want) |

Changing the partition count changes `% partitions`, so **existing keys move
to different partitions**. Pick the count up front.

## 2. Files changed

```
scripts/kafka.sh               run any kafka-*.sh tool in the broker container
data/clickstream-keyed.txt     12 events: headers#key|value, 5 customers
data/clickstream-nokey.txt     6 events: value only
Makefile                       + `make topics`, `make clickstream-topic`
```

Line format in the keyed file: `source:web,schema:v1#customer-1|{"customerId":1,...}`.
The headers come before `#`, then the key, then `|`, then the value.

## 3. Commands and expected output

Run everything from the project root, with the stack up (`make ready`).

### 3.1 Create the clickstream topic and describe it

```bash
make clickstream-topic
```

```bash
scripts/kafka.sh topics --describe --topic shop.app.clickstream
```

Expected output:

```
Created topic shop.app.clickstream.
Topic: shop.app.clickstream  PartitionCount: 3  ReplicationFactor: 1  Configs: min.insync.replicas=1,retention.ms=604800000
    Partition: 0  Leader: 1  Replicas: 1  Isr: 1
    Partition: 1  Leader: 1  Replicas: 1  Isr: 1
    Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

- `Leader: 1`: broker 1 serves the partition.
- `Isr: 1`: the in-sync replica set is just that one broker. With RF 3 you'd see `Isr: 1,2,3`.
- You may see a warning about `.` and `_` in topic names colliding in metric names. It's harmless here, because we never mix `shop.app` with `shop_app`.

### 3.2 Produce keyed records with headers

```bash
scripts/kafka.sh console-producer --topic shop.app.clickstream \
  --reader-property parse.key=true --reader-property key.separator='|' \
  --reader-property parse.headers=true --reader-property headers.delimiter='#' \
  < data/clickstream-keyed.txt
```

It prints nothing on success. Check where the records went. `get-offsets`
prints `topic:partition:end-offset`, and the end offset is the number of
records in that partition:

```bash
scripts/kafka.sh get-offsets --topic shop.app.clickstream
```

```
shop.app.clickstream:0:5
shop.app.clickstream:1:5
shop.app.clickstream:2:2
```

### 3.3 Consume and print the record metadata

```bash
scripts/kafka.sh console-consumer --topic shop.app.clickstream --from-beginning --max-messages 12 \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --formatter-property print.key=true --formatter-property print.headers=true
```

```
Partition:0  Offset:0  source:web,schema:v1  customer-1  {"customerId":1,"type":"PAGE_VIEW",...,"seq":1}
Partition:0  Offset:1  source:web,schema:v1  customer-1  {..."type":"ADD_TO_CART",...,"seq":2}
Partition:0  Offset:2  source:web,schema:v1  customer-1  {..."page":"/cart","seq":3}
Partition:0  Offset:3  source:web,schema:v1  customer-5  {..."seq":1}
Partition:0  Offset:4  source:web,schema:v1  customer-1  {..."type":"CHECKOUT_STARTED","seq":4}
Partition:1  Offset:0  source:app,schema:v1  customer-3  ...
Partition:1  ...       customer-4 / customer-3 ...
Partition:2  Offset:0  source:web,schema:v1  customer-2  ...
Partition:2  Offset:1  source:web,schema:v1  customer-2  ...
Processed a total of 12 messages
```

What this shows:
- **Keys stick:** customers 1 and 5 are in partition 0, customers 3 and 4 in partition 1, and customer 2 in partition 2.
- **Per-key order holds:** customer-1's `seq` reads 1, 2, 3, 4.
- **There's no global order:** the file had customer-2's first event second, but here it prints last. The consumer reads partitions in whatever order it likes.
- **Offsets are per partition:** every partition starts at 0.
- Partition 2 has only 2 records, so hashing a few keys gives **skew**. A hot key, like one customer with 10k events, overloads one partition.
- You may see a note at the top about KIP-848 (the new consumer rebalance protocol). It's informational, and we'll come back to it in M8.

### 3.4 Records with no key: the sticky partitioner

Use a scratch topic, so the clickstream topic stays clean for M4:

```bash
scripts/kafka.sh topics --create --topic lab.m3.scratch --partitions 3 --replication-factor 1
```

```bash
scripts/kafka.sh console-producer --topic lab.m3.scratch < data/clickstream-nokey.txt
```

```bash
scripts/kafka.sh get-offsets --topic lab.m3.scratch
```

In our run, **all 6 went to one partition** (your partition number may differ):

```
lab.m3.scratch:0:0
lab.m3.scratch:1:0
lab.m3.scratch:2:6
```

Now send 6 records, one producer run each, so each becomes its own batch:

```bash
for i in 1 2 3 4 5 6; do echo "{\"type\":\"PING\",\"n\":$i}" | scripts/kafka.sh console-producer --topic lab.m3.scratch; done
```

```bash
scripts/kafka.sh get-offsets --topic lab.m3.scratch
```

Now they spread out. Ours went 3 to one partition and 3 to another. No key
means no control: fine for metrics, wrong for anything that needs per-entity
order.

### 3.5 One partition: total order (and no parallelism)

```bash
scripts/kafka.sh topics --create --topic lab.m3.single --partitions 1 --replication-factor 1
```

```bash
scripts/kafka.sh console-producer --topic lab.m3.single \
  --reader-property parse.key=true --reader-property key.separator='|' \
  --reader-property parse.headers=true --reader-property headers.delimiter='#' \
  < data/clickstream-keyed.txt
```

```bash
scripts/kafka.sh console-consumer --topic lab.m3.single --from-beginning --max-messages 12 \
  --formatter-property print.offset=true --formatter-property print.key=true
```

The records come back in **exactly the file order**, at offsets 0–11. That's
global order, but at most one consumer in a group can read this topic.

### 3.6 Consumer groups: committed offsets and lag

Read with a group, so the position gets saved:

```bash
scripts/kafka.sh console-consumer --topic shop.app.clickstream --group m3-reader --from-beginning --max-messages 12
```

```bash
scripts/kafka.sh consumer-groups --describe --group m3-reader
```

```
Consumer group 'm3-reader' has no active members.
GROUP      TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
m3-reader  shop.app.clickstream  0          5               5               0
m3-reader  shop.app.clickstream  1          5               5               0
m3-reader  shop.app.clickstream  2          2               2               0
```

- `CURRENT-OFFSET` is the group's **committed** position: the next offset it will read.
- `LOG-END-OFFSET` is where the next new record will be written.
- `LAG` is the difference: how far behind the group is.

Produce 12 more records, then describe the group again. It now shows
`LAG` > 0:

```bash
scripts/kafka.sh console-producer --topic shop.app.clickstream \
  --reader-property parse.key=true --reader-property key.separator='|' \
  --reader-property parse.headers=true --reader-property headers.delimiter='#' \
  < data/clickstream-keyed.txt
```

```bash
scripts/kafka.sh consumer-groups --describe --group m3-reader
```

Read again **without** `--from-beginning`. The group resumes from its
committed offsets and gets only the 12 new records:

```bash
scripts/kafka.sh console-consumer --topic shop.app.clickstream --group m3-reader --max-messages 12 \
  --formatter-property print.offset=true
```

**Replay** by moving the group back. Always `--dry-run` first. The group must
have no active members.

```bash
scripts/kafka.sh consumer-groups --group m3-reader --topic shop.app.clickstream --reset-offsets --to-earliest --dry-run
```

```bash
scripts/kafka.sh consumer-groups --group m3-reader --topic shop.app.clickstream --reset-offsets --to-earliest --execute
```

```bash
scripts/kafka.sh consumer-groups --describe --group m3-reader
```

`LAG` now equals the whole topic: the next read replays everything. The data
was never deleted; only the group's pointer moved. That's a log, not a queue.
Other reset targets include `--to-offset N`, `--shift-by -3` and
`--to-datetime 2026-12-05T08:00:00.000`.

### 3.7 Typo'd topic name (auto-create is off)

```bash
echo hello | scripts/kafka.sh console-producer --topic shop.app.clikstream
```

It prints repeated
`WARN ... {shop.app.clikstream=UNKNOWN_TOPIC_OR_PARTITION}`, and after
`max.block.ms` (60 s) the send fails. Press Ctrl-C to stop it sooner. With
auto-create on, this would have silently created a junk topic.

### 3.8 Clean up the scratch topics and group

Keep `shop.app.clickstream`; M4 uses it.

```bash
scripts/kafka.sh topics --delete --topic lab.m3.scratch
```

```bash
scripts/kafka.sh topics --delete --topic lab.m3.single
```

```bash
scripts/kafka.sh consumer-groups --delete --group m3-reader
```

```bash
make topics
```

## 4. Inspect in Kafka UI

At http://localhost:8080, go to Topics, then `shop.app.clickstream`:
- **Overview:** 3 partitions, and the message count per partition.
- **Messages:** filter by partition, and open a record to see its key, headers, value, offset and timestamp.
- **Consumers:** `m3-reader` with lag per partition (while it exists).

## 5. Exercise

1. Run `scripts/kafka.sh console-producer --topic shop.app.clickstream --reader-property parse.key=true --reader-property key.separator='|'`. Type `customer-1|{"seq":99}` and press Ctrl-D. Which partition did it land in? Predict it first.
2. Make a 6-partition scratch topic and produce the keyed file into it. Does customer-1 land in the same partition number as before? Why not? What does that mean for adding partitions to a live topic?
3. With `m3-reader` caught up, run `--reset-offsets --shift-by -2 --execute`. How many records does the next read return, and from which offsets?
4. Run a consumer with `--group m3-reader` in two terminals at once, then run `consumer-groups --describe --group m3-reader --members`. How were the 3 partitions split?

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `Error: No such container: shop-kafka` | The stack is down. Run `make up`. |
| `TopicExistsException` | The topic already exists. Use `--if-not-exists`, or delete it first. |
| Consumer prints nothing and doesn't exit | No `--from-beginning`, so a new group starts at the **end**. Or the group has no lag left. Add `--max-messages`, or press Ctrl-C. |
| `TimeoutException` at the end | You used `--timeout-ms` and it expired. That's normal. `--max-messages N` exits cleanly instead. |
| `Assignments can only be reset if the group ... is inactive` | A consumer in that group is still running. Stop it first. |
| Keys show as `null` | You forgot `--reader-property parse.key=true`, so the whole line became the value. |
| Headers show as `NO_HEADERS` | Headers need `parse.headers=true` and `headers.delimiter`. |
| Deprecation warnings for `--property` | Use `--reader-property` / `--formatter-property` (Kafka 4.x). |

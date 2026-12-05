# Milestone 8: partitions, consumer groups, rebalances, replay, retention

Six experiments. Each one has a prediction to make, commands, what you'll
observe (real output from this lab), and the rule it teaches.

## 0. Setup and new tools

| Change | Why |
|---|---|
| `docker-compose.yml`: `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS: 10000` | The broker looks for expired data every 5 min by default. 10 s makes retention watchable. **Lab-only.** |
| `INSTANCE=A scripts/app.sh ...` | Names the process `A` on every log line and the container `shop-app-A`, so you can tell group members apart and kill a specific one. |
| `consume-clicks --group-protocol classic\|consumer` | Picks the rebalance protocol (Experiment 2). |
| `consume-clicks --max-poll-interval-ms N` | Makes the slow-consumer problem quick to reproduce (Experiment 3). |
| `ClickstreamConsumer` handles `CommitFailedException` | When the group has removed the consumer, it logs, keeps the work (which will be duplicated), and rejoins instead of crashing. |
| `scripts/group-watch.sh <group>` | Refreshes a group's members, assignment and lag every 2 s. |

Apply the broker change once (it keeps your data), then rebuild the app:

```bash
docker compose up -d --wait kafka
```

```bash
make app-build
```

**A note on zsh** (the macOS default shell): `P="--a x --b y"; cmd $P` passes
**one** argument in zsh, not four. Type the options out in full, as the
commands below do, or put them in a bash script.

---

## Experiment 1: keys, partitions, and why you shouldn't add partitions later

**Predict:** you produce the same keyed file before and after growing a topic
from 3 to 6 partitions. Does `customer-1` stay in the same partition?

```bash
scripts/kafka.sh topics --create --topic lab.m8.keys --partitions 3 --replication-factor 1
```

```bash
scripts/kafka.sh console-producer --topic lab.m8.keys --reader-property parse.key=true --reader-property 'key.separator=|' --reader-property parse.headers=true --reader-property 'headers.delimiter=#' < data/clickstream-keyed.txt
```

```bash
scripts/kafka.sh topics --alter --topic lab.m8.keys --partitions 6
```

```bash
scripts/kafka.sh console-producer --topic lab.m8.keys --reader-property parse.key=true --reader-property 'key.separator=|' --reader-property parse.headers=true --reader-property 'headers.delimiter=#' < data/clickstream-keyed.txt
```

```bash
scripts/kafka.sh console-consumer --topic lab.m8.keys --from-beginning --max-messages 24 --formatter-property print.partition=true --formatter-property print.key=true --formatter-property print.value=false | sort -u
```

**Observed:**

```
3 partitions:        customer-1->p0 customer-2->p2 customer-3->p1 customer-4->p1 customer-5->p0
after growing to 6:  customer-1->p0 AND p3,  customer-3->p1 AND p4,  the others unchanged
```

**Rule:** partition = `hash(key) % partitionCount`. Changing the count moves
some keys. Their old events stay in the old partition and new events go to
the new one, so **per-key ordering breaks** across the change. Choose
partition counts up front, sized for future consumer parallelism. If you must
grow, drain the consumers first, or create a new topic and migrate.

---

## Experiment 2: scaling a group, and the two rebalance protocols

**Predict:** 4 instances in one group on a 3-partition topic. How many do
work? When an instance dies, which others are interrupted?

Open one terminal to keep the topic busy (about 50 s of traffic):

```bash
scripts/app.sh produce-clicks --count 500 --delay-ms 100
```

Watch the group in a second terminal:

```bash
scripts/group-watch.sh m8-classic
```

Start four members, one terminal each, a few seconds apart:

```bash
INSTANCE=A scripts/app.sh consume-clicks --group m8-classic --group-protocol classic --batch-size 5
```

```bash
INSTANCE=B scripts/app.sh consume-clicks --group m8-classic --group-protocol classic --batch-size 5
```

```bash
INSTANCE=C scripts/app.sh consume-clicks --group m8-classic --group-protocol classic --batch-size 5
```

```bash
INSTANCE=D scripts/app.sh consume-clicks --group m8-classic --group-protocol classic --batch-size 5
```

Then kill one member hard:

```bash
docker kill shop-app-B
```

Repeat the whole experiment with `--group m8-k848 --group-protocol consumer`.

**Observed, `classic` protocol** (with the default eager assignor):

```
[A] partitions ASSIGNED [0, 1, 2]
[A] partitions REVOKED [0, 1, 2]        <- B joins: EVERYONE gives up EVERYTHING
[A] partitions ASSIGNED [2]
[B] partitions ASSIGNED [0, 1]
[B] partitions REVOKED [0, 1]           <- C joins: again, everyone stops
[A] partitions REVOKED [2]              <- A's partition 2 is revoked although it never moves
...
[D] partitions ASSIGNED []              <- 4th member, 3 partitions: idle
(kill a member) ... ~45 s later: all members REVOKED and re-ASSIGNED
```

**Observed, `consumer` protocol (KIP-848):**

```
[A] partitions ASSIGNED [0, 1, 2]
[A] partitions REVOKED [2]              <- B joins: only the partition that moves is revoked
[B] partitions ASSIGNED [2]
[A] partitions REVOKED [1]              <- C joins: A keeps 0 the whole time
[C] partitions ASSIGNED [1]
[D] partitions ASSIGNED []              <- idle (ASSIGNED [] = "nothing new for you")
(docker kill shop-app-B) ... ~46 s later:
[D] partitions ASSIGNED [2]             <- only B's partition moves; A and C never stopped
```

`scripts/kafka.sh consumer-groups --describe --group m8-k848 --members`
shows `#PARTITIONS` 1/1/1/0, then 1/1/1 after the kill.

**Rules:**
- **Partitions cap parallelism.** The 4th member of a 3-partition group sits idle as a hot standby.
- **A hard kill costs a session timeout** (45 s here) before the group notices. A clean `close()` (Ctrl-C) leaves immediately.
- **The classic eager protocol is stop-the-world.** Every membership change pauses every member. KIP-848 (`group.protocol=consumer`, available from Kafka 4.0) is **incremental**: the broker computes assignments and moves only what must move. The classic protocol can also be incremental with `partition.assignment.strategy=CooperativeStickyAssignor`.

---

## Experiment 3: the slow consumer, and the rebalance loop

**Predict:** each record takes 400 ms, a poll returns 50 records, and
`max.poll.interval.ms` is 10 s. What happens?

```bash
INSTANCE=S scripts/app.sh consume-clicks --group m8-slow --batch-size 50 --max-poll 50 --delay-ms 400 --max-poll-interval-ms 10000
```

Let it run for about 60 s, then press Ctrl-C and check what it processed:

```bash
scripts/app.sh check-clicks --group m8-slow
```

**Observed:**

```
[S] poll returned 50 records from partitions [0]
[S] ConsumerCoordinator  consumer poll timeout has expired ... longer than the configured max.poll.interval.ms
[S] wrote 50 records (batch full) total written=50
[S] commit REJECTED: removed from the group (time between polls > max.poll.interval.ms = 10000 ms).
    These 50 written records will be re-delivered (duplicates). Rejoining on next poll.
[S] partitions LOST [...-0, ...-1, ...-2]
[S] partitions ASSIGNED [0, 1, 2]
[S] poll returned 50 records from partitions [0]      <- THE SAME 50 again
... (repeats)

part topic[b,e)  committed  written  duplicates  missing  pending
0    [0,421)     -          50       100         0        371
```

**Rule:** `max.poll.interval.ms` bounds the time **between `poll()`
calls**, so it bounds how long you can spend processing one poll's records.
Go over it, and the consumer is removed, its commit is rejected, and the same
records come back. Here the group made **zero progress** and processed the
same 50 records three times. Fixes, roughly in order:
1. Lower `max.poll.records`.
2. Make processing faster.
3. Raise `max.poll.interval.ms`.
4. Process asynchronously, while still committing only finished work.

**`LOST` vs `REVOKED`:** revoked means "hand these over cleanly: you may
commit". Lost means "you were already removed: don't commit, someone else
may own them".

---

## Experiment 4: replay from offsets (by time, by count, by offset)

The group must be stopped (no active members). Always `--dry-run` first.

```bash
scripts/kafka.sh consumer-groups --describe --group m8-k848
```

```bash
scripts/kafka.sh consumer-groups --group m8-k848 --topic shop.app.clickstream --reset-offsets --to-datetime 2026-12-05T14:54:32.000 --dry-run
```

Use a time from the last few minutes, in **UTC**, because the broker's clock
is UTC. Then try the other targets:

```bash
scripts/kafka.sh consumer-groups --group m8-k848 --topic shop.app.clickstream --reset-offsets --shift-by -10 --dry-run
```

```bash
scripts/kafka.sh consumer-groups --group m8-k848 --topic shop.app.clickstream:1 --reset-offsets --to-offset 5 --dry-run
```

**Observed** (committed 421 / 403 / 206):

```
--to-datetime 14:54:32  ->  p0 219   p1 205   p2 106     (first record at/after that time, per partition)
--shift-by -10          ->  p0 411   p1 393   p2 196
shop.app.clickstream:1 --to-offset 5  ->  p1 5           (one partition only)
```

Replace `--dry-run` with `--execute` to apply it, then start the consumer:
it re-reads from there.

**Rules:**
- A replay moves **one group's** pointer. The data and the other groups are untouched (log, not queue).
- `--to-datetime` uses the per-partition **time index**: every record has a timestamp.
- Replays are only safe if the consumer is idempotent. M6 proved the projector is: `duplicates=14, applied=0`.
- Rebuilding a read model = empty the sink + reset its group to earliest, which works because the CDC topics are compacted (M5).

---

## Experiment 5: retention deletes data, even unread data

**Predict:** a group commits offset 5, then stops. Retention is 30 s. What
does it read when it comes back a minute later?

```bash
scripts/kafka.sh topics --create --topic lab.m8.ret2 --partitions 1 --replication-factor 1 --config retention.ms=30000 --config segment.ms=5000
```

```bash
scripts/app.sh produce-clicks --topic lab.m8.ret2 --count 20
```

```bash
scripts/app.sh consume-clicks --topic lab.m8.ret2 --group m8-ret2 --max-poll 5 --batch-size 5 --crash-before-commit 10
```

```bash
sleep 8; scripts/app.sh produce-clicks --topic lab.m8.ret2 --count 5
```

The second produce rolls a new segment; only closed segments are deleted.

```bash
sleep 45; scripts/kafka.sh get-offsets --topic lab.m8.ret2 --time -2
```

`--time -2` gives the earliest offset still stored. Then:

```bash
KAFKA_LOG_LEVEL=INFO scripts/app.sh consume-clicks --topic lab.m8.ret2 --group m8-ret2 --idle-exit-ms 2000 | grep -E "out of range|Resetting offset"
```

**Observed:**

```
committed next offsets {0=5}                      <- group is behind: 5..19 unread
earliest now: 25                                  <- retention deleted offsets 0..24
FetchCollector  Fetch position FetchPosition{offset=5, ...} is out of range ...
SubscriptionState  Resetting offset for partition lab.m8.ret2-0 to position FetchPosition{offset=25, ...}
```

**Rules:**
- Retention is time- or size-based (`retention.ms`, `retention.bytes`), never "when consumed". It works on whole **segments**, so a segment must roll before it can be deleted.
- A group whose committed offset falls **before the log start** hits *offset out of range*. With `auto.offset.reset=earliest` it **silently skips** the deleted records (here 5–24). With `latest` it skips even more. With `none` it **fails loudly**, which is what you want for data you can't afford to lose.
- In production, alert on **consumer lag in time**, so you see a lagging group long before retention catches up with it.

---

## Experiment 6: compaction keeps the latest value per key

**Predict:** three versions of `KB-101`, two of `MS-202`, and a tombstone for
`HD-404`. What's left after the cleaner runs?

```bash
scripts/kafka.sh topics --create --topic lab.m8.compact --partitions 1 --replication-factor 1 --config cleanup.policy=compact --config segment.ms=5000 --config min.cleanable.dirty.ratio=0.01 --config delete.retention.ms=5000
```

```bash
printf 'sku-KB-101|{"price":"89.99"}\nsku-MS-202|{"price":"29.50"}\nsku-HD-404|{"price":"39.95"}\nsku-KB-101|{"price":"84.99"}\nsku-KB-101|{"price":"79.99"}\nsku-MS-202|{"price":"27.00"}\nsku-HD-404|NULL\n' | scripts/kafka.sh console-producer --topic lab.m8.compact --reader-property parse.key=true --reader-property 'key.separator=|' --reader-property null.marker=NULL
```

`null.marker=NULL` turns the text `NULL` into a real null value, which is a
tombstone. Then roll the segment twice so the cleaner can act:

```bash
sleep 7; printf 'sku-ZZ-999|{"price":"1.00"}\n' | scripts/kafka.sh console-producer --topic lab.m8.compact --reader-property parse.key=true --reader-property 'key.separator=|'
```

```bash
sleep 40; printf 'sku-ZZ-998|{"price":"2.00"}\n' | scripts/kafka.sh console-producer --topic lab.m8.compact --reader-property parse.key=true --reader-property 'key.separator=|'
```

```bash
sleep 25; scripts/kafka.sh console-consumer --topic lab.m8.compact --from-beginning --timeout-ms 3000 --formatter-property print.offset=true --formatter-property print.key=true
```

**Observed:**

```
before:  0 KB-101 89.99 | 1 MS-202 29.50 | 2 HD-404 39.95 | 3 KB-101 84.99 | 4 KB-101 79.99 | 5 MS-202 27.00 | 6 HD-404 null
after:   4 KB-101 79.99 | 5 MS-202 27.00 | 7 ZZ-999 1.00 | 8 ZZ-998 2.00
```

**Rules:**
- Compaction keeps the **last record per key**. **Offsets never change**, so gaps are normal.
- A tombstone (`null` value) deletes the key, and after `delete.retention.ms` the tombstone itself is removed. A consumer that is offline longer than that never sees the delete, which is why it's 1 day by default.
- The active segment is never cleaned, so recent duplicates are always visible.
- This is why the CDC topics (M5) can rebuild a read model from scratch: they hold the latest state of every row, forever.

---

## Delivery guarantees: what this lab actually provides

| Setting / technique | Gives you | Where you saw it |
|---|---|---|
| `acks=all` + idempotent producer | No duplicates or reordering **from the producer's own retries**. With RF 1, "all in-sync replicas" is just 1 broker, so there's no protection against disk loss. | M4 |
| Commit **after** durable processing | **At-least-once**: crash = duplicates, never loss | M4 §3.4, M6 |
| Auto-commit with buffered/async work | At-**most**-once for buffered records: crash = loss | M4 §3.5 |
| Dedupe table in the same DB transaction | **Effectively-once effects** in the sink | M6 replay: `duplicates=14, applied=0` |
| Kafka transactions (`read_committed`, `sendOffsetsToTransaction`) | Exactly-once for **Kafka → Kafka** processing only | Not used here (M9 explains) |
| Retention / `auto.offset.reset` | Can **silently skip** data for a lagging group | Experiment 5 |

## Exercise

1. A topic has 12 partitions, and you run 5 instances of a consumer. How are partitions split? What changes at 13 instances?
2. Why does killing an *idle* member still pause all members under the classic eager protocol?
3. In Experiment 3, choose new values for `--max-poll` and `--max-poll-interval-ms` that fix the loop at 400 ms/record. Prove it with `check-clicks` (pending should fall to 0).
4. You must rebuild `sink.customer_order_summary` after a bug fix. Write the exact command sequence (hint: M6 `sink-reset` plus a group reset).
5. When would you set `auto.offset.reset=none`? What would you do when it fires?

## Cleanup

Delete each lab topic:

```bash
scripts/kafka.sh topics --delete --topic lab.m8.keys
```

```bash
scripts/kafka.sh topics --delete --topic lab.m8.ret2
```

```bash
scripts/kafka.sh topics --delete --topic lab.m8.compact
```

Then list the leftover groups and delete each one with
`scripts/kafka.sh consumer-groups --delete --group <name>`:

```bash
scripts/kafka.sh consumer-groups --list | grep m8-
```

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Conflict. The container name "/shop-app-A" is already in use` | An instance named A is still running. Stop it with `docker stop shop-app-A`, or pick another `INSTANCE`. |
| Retention offsets don't move | Did you recreate Kafka with the 10 s check interval? Check with `scripts/kafka.sh configs --entity-type brokers --entity-name 1 --describe --all \| grep retention.check`. A new segment must also roll (produce again after `segment.ms`). |
| Compaction shows every record | The cleaner needs a rolled segment, a dirty ratio over the minimum, and `log.cleaner.backoff.ms` (15 s). Produce again after `segment.ms`, then wait 30–60 s. |
| `--group-protocol consumer` fails with `UnsupportedVersionException` | The broker is older than 4.0. This lab's 4.3.2 supports it. |
| `--to-datetime` puts every partition at the end | The time is in the future relative to the broker's UTC clock. Use UTC. |
| A one-liner with `$P` options fails with the CLI usage text | That's zsh word splitting. Type the options out, or use bash. |

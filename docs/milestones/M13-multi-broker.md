# Milestone 13: a 3-broker cluster, with replication, failover and the controller quorum

Step 3 of the M10 roadmap. Milestones 1–12 ran on **one** broker with
replication factor 1: if it went down, Kafka was down, and if its disk died,
the data was gone. Here you run a real cluster, break it on purpose, and
watch what Kafka guarantees and what it refuses to do.

## 1. Concept

### Replicas, leaders, ISR

Every partition has **RF** copies (replicas) on different brokers. One is the
**leader** and serves all reads and writes; the others are **followers** that
copy from it. The **ISR** (in-sync replicas) is the set of replicas that are
caught up. A follower silent for `replica.lag.time.max.ms` (10 s here) is
removed from it.

```
p2  leader=1  replicas=1,2,3  isr=1,2,3      healthy
kill broker 1 (and wait ~9 s for its session to expire)
p2  leader=2  replicas=1,2,3  isr=2,3        new leader = another ISR member; nothing lost
```

**Only ISR members can become leader** (`unclean.leader.election.enable=false`).
An out-of-sync replica would be missing records, so electing it would
silently lose data.

### `acks` and `min.insync.replicas`: durability vs availability

| Producer `acks` | The broker confirms a write when… | With RF 3, `min.insync.replicas=2` |
|---|---|---|
| `all` | the leader **and** every in-sync replica have it, **and** the ISR has at least `min.insync.replicas` members | Survives 1 broker failure. With 2 down, writes are **refused** (`NOT_ENOUGH_REPLICAS`). |
| `1` | the leader alone has it | Always accepted while a leader exists, but may be **lost** if that leader dies before followers copy it |
| `0` | it's sent (no confirmation) | Fastest, no guarantee at all |

RF 3 + `min.insync.replicas=2` + `acks=all` is the standard production
choice. It tolerates one broker down, and it **stops accepting writes rather
than lose them** when two are down.

### The KRaft controller quorum

Cluster **metadata** (topics, partition leaders, ISRs, ACLs) is managed by
the **controllers**, a Raft quorum. One is the active controller. It needs a
**majority of voters** (2 of 3) to make any change. In this lab each node is
both broker and controller (*combined mode*, fine for small clusters).
Production clusters usually run **dedicated** controllers (3 or 5) on
separate machines.

| Nodes down (of 3) | Data (RF 3, min ISR 2, acks=all) | Metadata (quorum) |
|---|---|---|
| 0 | read/write | changes OK |
| 1 | read/write (new leaders elected) | changes OK (2 of 3 voters) |
| 2 | writes refused; reads only from leaders that are still up | **frozen**: no elections, no new topics, no ISR changes |

### What this milestone adds

| Piece | What |
|---|---|
| `docker-compose.cluster.yml` | 3 nodes, `apache/kafka:4.3.2`, each broker + controller; RF 3, `min.insync.replicas` 2, unclean election off; a **separate compose project** (`shopstream-cluster`) with its own network and volumes, so the main lab is untouched |
| `scripts/cluster.sh` | `up`, `status` (quorum leader), `describe <topic>` (leader/replicas/ISR), `kafka <tool>`, `stop/kill/start <n>`, `app <command>` (runs the Java app on the cluster's network), `down`, `clean` |
| `produce-clicks --acks all\|1\|0` | Compare durability settings. Idempotence is automatically off for `acks` 1/0, because it requires `all`. |
| `scripts/cluster-test.sh` + CI job `cluster` | 12 assertions for everything below |

## 2. Files changed

```
docker-compose.cluster.yml        the 3-node cluster
scripts/cluster.sh                manage / inspect / break the cluster; run the app against it
scripts/cluster-test.sh           12-assertion integration test (CI job "cluster")
scripts/app.sh                    APP_NETWORK / APP_BOOTSTRAP overrides (used by cluster.sh app)
app/src/main/java/lab/shop/clickstream/ClickstreamProducer.java   --acks all|1|0
.github/workflows/ci.yml          + job "cluster" (runs in parallel with "integration")
Makefile, README.md               cluster-up/status/down/clean/test
```

## 3. Experiments (real output)

Start the cluster (about 20 s). The main lab can keep running; the cluster
uses about 1.5 GB more memory.

```bash
make app-build
```

```bash
make cluster-up
```

```
LeaderId:               1           <- the active controller
CurrentVoters:          [{"id": 1, ...}, {"id": 2, ...}, {"id": 3, ...}]
  kafka-1: running   kafka-2: running   kafka-3: running
```

### 3.1 A replicated topic

```bash
scripts/cluster.sh kafka topics --create --topic shop.ha.clicks --config min.insync.replicas=2
```

```bash
scripts/cluster.sh describe shop.ha.clicks
```

```
PartitionCount: 6  ReplicationFactor: 3  Configs: min.insync.replicas=2,unclean.leader.election.enable=false
  p0  leader=2     replicas=2,3,1   isr=2,3,1
  p2  leader=1     replicas=1,2,3   isr=1,2,3
  p3  leader=1     replicas=1,3,2   isr=1,3,2      <- leaders spread over all 3 brokers
```

### 3.2 Kill a leader mid-stream: nothing is lost

Start producing 300 records (one every 100 ms):

```bash
scripts/cluster.sh app produce-clicks --topic shop.ha.clicks --count 300 --delay-ms 100
```

While that's running, in a second terminal:

```bash
scripts/cluster.sh kill 1
```

```
Done. records per partition: {0=51, 1=50, 2=74, 3=61, 4=64}  failures: 0
  (one WARN: Connection to node 1 ... could not be established)

after failover:
  p2  leader=2     replicas=1,2,3   isr=2,3          <- was led by 1
  p3  leader=3     replicas=1,3,2   isr=3,2          <- was led by 1
```

Now prove nothing was lost:

```bash
scripts/cluster.sh app consume-clicks --topic shop.ha.clicks --group m13-verify --idle-exit-ms 4000
```

```bash
scripts/cluster.sh app check-clicks --topic shop.ha.clicks --group m13-verify
```

```
part topic[b,e)  committed  written  duplicates  missing
0    [0,51)      51         51       0           0
...
RESULT: no data loss
```

Two things to notice:
- After a **kill -9**, for about **9 s** (`broker.session.timeout.ms`) the cluster still lists broker 1 as leader. The controller only fences a broker once its heartbeats stop for a full session. A graceful `stop` hands leadership off immediately.
- The producer **retried** through the failover, so the application saw no failures. With `acks=all` and idempotence, those retries can't duplicate or reorder records.

### 3.3 `min.insync.replicas`: refusing writes rather than risking them

With broker 1 still down, create a topic that requires **3** in-sync
replicas:

```bash
scripts/cluster.sh kafka topics --create --topic shop.ha.strict --partitions 3 --config min.insync.replicas=3
```

```bash
scripts/cluster.sh app produce-clicks --topic shop.ha.strict --count 3 --acks all
```

```bash
scripts/cluster.sh app produce-clicks --topic shop.ha.strict --count 3 --acks 1
```

```
acks=all: FAILED ... TimeoutException: Expiring 1 record(s) ... 45001 ms has passed    (3 of 3 failed, 47 s)
          broker log: NotEnoughReplicasException: The size of the current ISR : 2 is insufficient
                      to satisfy the min.isr requirement of 3 for partition shop.ha.strict-0
          (the producer got NOT_ENOUGH_REPLICAS 48 times; it's retriable, so it kept trying until delivery.timeout.ms)
acks=1:   sent ... partition=0 offset=0  ...  failures: 0        <- accepted, but held by fewer replicas than the topic demands
```

### 3.4 The broker comes back

```bash
scripts/cluster.sh start 1
```

```bash
scripts/cluster.sh describe shop.ha.clicks
```

```
~5 s:  p0..p5  isr=1,2,3                      <- caught up from the leaders, back in every ISR
       p2 leader=1, p3 leader=1               <- preferred-leader rebalance: the FIRST replica leads again
```

Without that rebalance, brokers 2 and 3 would keep all the leader load.
`leader.imbalance.check.interval.seconds` is 20 s here (default 300 s).

### 3.5 Kill the active controller

```bash
scripts/cluster.sh status
```

Note the `LeaderId`, then kill that node, using its number:

```bash
scripts/cluster.sh kill 2
```

```bash
scripts/cluster.sh status
```

```
active controller: node 2 (epoch 3)
new controller:    node 3 (epoch 4)
Created topic shop.ha.after-failover.          <- metadata changes still work: 2 of 3 voters
```

### 3.6 Lose the quorum

```bash
scripts/cluster.sh kill 1
```

```bash
scripts/cluster.sh kill 2
```

```bash
scripts/cluster.sh kafka topics --create --topic shop.ha.noquorum --partitions 1
```

```
only kafka-3 alive (1 of 3 voters: NO majority)
create topic -> no answer (hangs until the client gives up)
quorum status -> unavailable
```

Bring both back, and a controller is elected and every ISR heals:

```bash
scripts/cluster.sh start 1
```

```bash
scripts/cluster.sh start 2
```

**Raft needs a majority**. That's why controller quorums have an **odd**
size (3 tolerates 1 failure, 5 tolerates 2). A 4th voter would add cost
without adding tolerance.

### Automated

```bash
make cluster-test
```

```
==== 12 passed, 0 failed ====     (about 2 min; starts a fresh cluster and wipes it at the end)
```

When you're done, stop the cluster and delete its volumes. The main lab
isn't touched:

```bash
make cluster-clean
```

## 4. A Compose pitfall this milestone hit

The first version of `cluster.sh` ran `docker compose -f
docker-compose.cluster.yml up`. The file says `name: shopstream-cluster`,
**but `COMPOSE_PROJECT_NAME=shopstream` in `.env` takes precedence over
`name:`**. So the cluster silently joined the *main* project and network. The
app couldn't find the network, and the main stack's
`make clean --remove-orphans` would have deleted the cluster's containers.
The fix is `docker compose -p shopstream-cluster …`, because `-p` beats both.
Check with:

```bash
docker inspect shop-c-kafka-1 --format '{{index .Config.Labels "com.docker.compose.project"}}'
```

It should print `shopstream-cluster`.

## 5. Inspect

| What | How |
|---|---|
| Who leads what, ISR per partition | `scripts/cluster.sh describe <topic>` |
| Active controller, voters | `make cluster-status` |
| Quorum replication lag | `scripts/cluster.sh kafka metadata-quorum describe --replication` |
| Under-replicated partitions (an alert in production) | `scripts/cluster.sh kafka topics --describe --under-replicated-partitions` |
| Partitions below min ISR (writes refused) | `scripts/cluster.sh kafka topics --describe --under-min-isr-partitions` |
| Move leadership back to preferred replicas now | `scripts/cluster.sh kafka leader-election --election-type preferred --all-topic-partitions` |

## 6. Exercise

1. RF 3, `min.insync.replicas=3`, `acks=all`: how many broker failures can writes survive? Why do almost nobody use this?
2. RF 2, `min.insync.replicas=1`: what's the worst case if one broker's disk dies right after a write that was acknowledged?
3. In 3.2 the producer saw `failures: 0`. Which producer settings made that possible, and what would `delivery.timeout.ms=5000` have changed?
4. Why should controller quorums have 3 or 5 voters, never 4?
5. With only `kafka-3` alive (3.6), can consumers still read partitions it already leads? Can a consumer group rebalance? Try it, and explain using the metadata table above.

## 7. Troubleshooting

| Symptom | Fix |
|---|---|
| `network shopstream-cluster_default not found` | The cluster was started without `-p shopstream-cluster` (see §4). Run `scripts/cluster.sh clean` and `make cluster-up`. |
| Cluster containers in the `shopstream` project | Same cause. Remove them with `docker compose -p shopstream -f docker-compose.cluster.yml down -v`, then `make cluster-up`. |
| Leader still shows a killed broker | Wait for `broker.session.timeout.ms` (about 9 s) after a `kill`. A `stop` (graceful) moves leadership immediately. |
| `acks=all` sends hang ~45 s then fail | ISR < `min.insync.replicas`: start the stopped broker(s). Check with `--under-min-isr-partitions`. |
| Commands hang with 2 nodes down | No controller quorum. Start a node. |
| Out of memory with both stacks running | `make down` (main lab) while experimenting with the cluster, or give Docker 8+ GB. |

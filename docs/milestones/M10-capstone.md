# Milestone 10: capstone, a checklist, and the road to production

## 1. The end-to-end proof

One command follows a single order through every hop, and prints the
evidence at each one:

```bash
make capstone
```

(It needs the stack up and the jar built: `make up`, `make app-build`.)

**Real output:**

```
### INSERT (expect op=c, before=null)
MySQL> INSERT INTO orders (id, customer_id, status, total_amount) VALUES (9001, 3, 'PLACED', 99.90);
  1. binlog    : mysql-bin.000008:111179   last GTID: ...:579
  2. Kafka     : shop.cdc.shop.orders gained 1 record(s):
                 p0@1  op=c  status: - -> PLACED  source.gtid=...:579  mysql-bin.000008:111073
  3. consumer  : OrderProjector  orders p0@1 c -> order 9001 PLACED; customer 3 summary{orders=2, ltv=268.85}
  4. sink      : order_state{status=PLACED, deleted=0, source_version=mysql-bin.000008:000000111073:000000}

### UPDATE (expect op=u with before AND after)
MySQL> UPDATE orders SET status = 'PAID' WHERE id = 9001;
  1. binlog    : mysql-bin.000008:113408   last GTID: ...:583
  2. Kafka     : p0@2  op=u  status: PLACED -> PAID  source.gtid=...:583  mysql-bin.000008:113261
  3. consumer  : orders p0@2 u -> order 9001 PLACED->PAID; ...
  4. sink      : order_state{status=PAID, deleted=0, source_version=mysql-bin.000008:000000113261:000000}

### DELETE (expect op=d with before only, then a tombstone)
MySQL> DELETE FROM orders WHERE id = 9001;
  1. binlog    : mysql-bin.000008:115648   last GTID: ...:587
  2. Kafka     : p0@3  op=d  status: PAID -> -  source.gtid=...:587
                 p0@4  TOMBSTONE (null value, same key: lets compaction drop order 9001)
  3. consumer  : orders p0@3 d -> order 9001 deleted; customer 3 summary{orders=1, ltv=168.95}
                 [projector] ... applied=1 duplicates=0 stale=0 tombstones=1
  4. sink      : order_state{status=PAID, deleted=1, source_version=mysql-bin.000008:000000115542:000000}
```

**How to read it:** the GTID ties the hops together. `...:583` is the
UPDATE's transaction in MySQL, and the same `source.gtid` appears on Kafka
record `p0@2`. The projector's dedupe id is that record's binlog position,
and the sink row stores the same position as `source_version`. Every arrow in
the pipeline can be checked.

The **automated** version of this proof (38 assertions, including
notifications, replay, the batch handoff and dead letters) runs on every PR:
`make e2e`, the CI job `integration`.

## 2. Capstone checklist: can you do this on your own?

Tick each one *without* looking at the docs. The command and the milestone
are there for checking afterwards.

### Kafka fundamentals
- [ ] Explain partition vs offset vs consumer-group offset, and why order exists only **within** a partition (M1, M3)
- [ ] Predict which partition a key lands on, and what adding partitions does to existing keys (M3, M8 exp. 1)
- [ ] Explain why a 1-broker lab uses RF 1 for *every* internal topic, and what that risks (M1, M2)
- [ ] Explain log vs queue: data stays after reading, and groups replay by moving offsets (M1, M3 §3.6)
- [ ] Tell retention (delete by age or size) apart from compaction (keep the latest per key, tombstones delete) (M8 exp. 5, 6)

### Producers and consumers
- [ ] Choose a key, and justify `acks=all` + idempotence, and what idempotence does **not** prevent (M4)
- [ ] Explain why "process, then commit" gives at-least-once, and show auto-commit losing data with `check-clicks` (M4 §3.4, 3.5)
- [ ] Shut a consumer down gracefully (`wakeup()`), and explain the 45 s wait after a crash (M4 §3.6)
- [ ] Scale a group, predict the idle member, and contrast classic vs KIP-848 rebalances (M8 exp. 2)
- [ ] Diagnose a rebalance loop from logs (`poll timeout has expired`, `commit REJECTED`) and fix it (M8 exp. 3)
- [ ] Replay a group by time, shift or offset, safely (`--dry-run` first) (M8 exp. 4)

### CDC with Debezium
- [ ] List the MySQL settings CDC needs, and why (`binlog_row_image=FULL`, GTID, `RESTRICT` foreign keys) (M2, M5)
- [ ] Register, inspect and fully reset a connector, and explain why deleting it doesn't reset its offsets (M5)
- [ ] Read an envelope: `op`, `before`/`after`, `source` (file, pos, gtid, snapshot), `ts_ms`, plus the tombstone (M5, M10)
- [ ] Explain snapshot vs streaming, and what a Connect restart does (graceful stop vs hard kill) (M5 §3.6, M9 §3.5)
- [ ] Explain why a CDC row change is not a business event, and build the translation (M6)
- [ ] Handle schema evolution: an added column (fine) vs a renamed column (poison) (M6, M9)

### Reliability
- [ ] Make a consumer idempotent with a dedupe table in the **same** DB transaction, and prove it by replaying (M6 §3.7)
- [ ] Signal and verify "the batch is done" instead of guessing from lag or quiet (M7)
- [ ] Classify failures (poison, transient, fatal) and route each correctly: DLQ, retry, or stop (M9)
- [ ] Replay a DLQ, and explain why a stale-event guard is needed (M9 §3.3)
- [ ] State exactly which delivery guarantee each hop of this lab provides, and where "exactly once" ends (M8, M9)

### Engineering practice
- [ ] Run `make lint test mutation e2e`, and explain what a surviving mutant tells you (CI)
- [ ] Ship a change through branch, PR, CI and review (CI, CodeRabbit)

## 3. Production topics: not covered by this lab

> **This lab is NOT production-ready, by design.** It has one broker, RF 1,
> plaintext, no authentication, demo passwords, and broker settings tuned
> for watching (a 10 s retention check). Each topic below is real work you'd
> need before running something like this in production.

| Area | What production needs | Why the lab skips it |
|---|---|---|
| **Encryption (TLS)** | TLS on every Kafka listener (client, inter-broker, controller), Connect REST and MySQL connections; certificate rotation | Plaintext keeps traffic readable while learning |
| **Authentication** | SASL/SCRAM or mTLS (or OAUTHBEARER) for clients; separate identities per service (projector, notifier, Connect, Debezium) | One anonymous listener |
| **Authorization (ACLs)** | Least privilege per principal: e.g. the projector may read `shop.cdc.shop.orders` and commit as group `projector`, and nothing else. Only Connect writes `shop.cdc.*`. | No principals means nothing to authorize |
| **Secrets** | Credentials in a secrets manager (Vault, a cloud secret store, Kubernetes secrets) injected at runtime; rotation; Connect config providers for them | `.env` with demo values (the lab does use `${env:...}` placeholders, the right pattern) |
| **Schema registry and contracts** | Avro, Protobuf or JSON Schema with a registry; compatibility rules (BACKWARD or FULL) enforced on every producer; versioned domain events | JSON with embedded schemas, so you can *see* the shape. M6/M9 showed the cost: a renamed column became poison at runtime instead of failing a compatibility check at deploy time. |
| **Multi-broker / HA** | ≥ 3 brokers across failure zones, **3 dedicated KRaft controllers**, RF 3, `min.insync.replicas=2`, `acks=all`, rack-aware replica placement, `unclean.leader.election=false` | One container that is broker and controller (M2 explains the trade-off) |
| **Capacity planning** | Partition counts sized for peak consumer parallelism **up front** (M8 exp. 1), throughput and retention sizing (bytes/s × retention × RF), disk headroom, quotas per client | Tiny data |
| **Monitoring and alerting** | Consumer lag **in time**, not only in messages (alert well before retention, M8 exp. 5); under-replicated partitions; ISR shrink; request latency; Connect task state; Debezium `MilliSecondsBehindSource`; DLQ growth; JMX → Prometheus/Grafana | Kafka UI, logs and CLI commands, to learn what the metrics mean |
| **Connector operations** | Debezium **heartbeats**; **incremental snapshots** via a signaling table (re-snapshot one table without stopping); schema history backup and recovery; binlog retention longer than the worst-case connector downtime; upgrade runbooks; replication-slot or server-id hygiene | Snapshot and reset by hand |
| **Backups and DR** | MySQL backups plus point-in-time recovery. **Kafka is not a backup.** Cross-cluster replication (MirrorMaker 2 / Cluster Linking) for DR; documented RPO/RTO; restore drills | Volumes on one laptop |
| **Data governance** | PII inventory; column exclusion or masking at the source (the lab excludes `password_hash`); retention policies per topic; GDPR erasure (tombstones only remove data **after** compaction, and copies in DLQs or sinks must be erased too); data contracts, ownership and lineage | One teaching dataset |
| **Delivery patterns not built here** | **Transactional outbox** (publish domain events from the source DB transaction instead of deriving them from CDC); **retry topics with delays** (M9 exp. 4); Kafka **transactions** for Kafka-to-Kafka exactly-once; **Kafka Streams** for stateful processing | Each deserves its own lab |
| **Deployment** | Containers on Kubernetes (e.g. Strimzi), resource limits, readiness/liveness probes tied to real readiness (M2's idea), rolling restarts that respect consumer-group rebalancing (static membership, KIP-848) | `docker compose` |

## 4. Next steps (suggested order)

1. **Add security locally:** a SASL/SCRAM listener and ACLs for the projector. Watch it fail without the ACL, then succeed with it.
2. **Add Apicurio or Confluent Schema Registry** with Avro converters on Debezium, then repeat M6's rename experiment and watch the compatibility check catch it.
3. **Go to 3 brokers** (RF 3, `min.insync.replicas=2`), kill one broker during `produce-clicks`, and watch leader election and the ISR.
4. **Build the outbox pattern** for `ORDER_PLACED` and compare it with M6's CDC-derived notifications.
5. **Monitor lag** with a Prometheus exporter and alert on lag in seconds.

## 5. Commands for the final run

```bash
make up
```

```bash
make app-build
```

```bash
make capstone
```

```bash
make lint test mutation e2e
```

```bash
make lab-reset
```

```bash
make down
```

`make up` waits for real readiness. `make capstone` is the narrated proof.
`make lint test mutation e2e` runs every CI check locally. `make lab-reset`
returns to seed data without wiping volumes. `make down` stops everything
and keeps the data (`make clean` wipes it).

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `stack not ready: run make up` | `make up` (first start takes 1–2 min). |
| `no jar: run make app-build` | Build first. Rebuild after pulling new code. |
| Capstone step 2 shows `gained 0 record(s)` | The connector isn't streaming. Check `scripts/connector.sh status`. After a `make clean`, run `make connector`. |
| Capstone step 3 shows nothing for order 9001 | The projector wasn't caught up, or it dead-lettered something: run `make dlq-list`. |
| `make lint test mutation e2e` stops at `mutation` | A change left a mutant alive. Open `app/target/pit-reports/index.html`, find the SURVIVED line, and add the assertion that kills it. |

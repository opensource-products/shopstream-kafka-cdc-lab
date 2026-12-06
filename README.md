# ShopStream: Kafka + Debezium learning lab

An ecommerce lab: MySQL (customers, products, orders, order_items, invoices)
goes through Debezium CDC into Kafka, then into Java consumers (a read-model
projector, email/SMS notifications, and a one-shot report).

Only Docker is needed on the host. Java 21 and Maven run inside a pinned Docker image.

## Milestones
| # | Topic | Doc |
|---|---|---|
| 1 | Kafka basics + tool check | [M01](docs/milestones/M01-kafka-basics.md) |
| 2 | Docker stack + readiness | [M02](docs/milestones/M02-docker-stack.md) |
| 3 | Kafka CLI | [M03](docs/milestones/M03-kafka-cli.md) |
| 4 | Java producer/consumer | [M04](docs/milestones/M04-java-producer-consumer.md) |
| 5 | MySQL binlog + Debezium | [M05](docs/milestones/M05-debezium-cdc.md) |
| 6 | Java CDC consumer + projector | [M06](docs/milestones/M06-cdc-consumers.md) |
| 7 | Completion-signal handoff | [M07](docs/milestones/M07-completion-handoff.md) |
| 8 | Partitions, groups, replay | [M08](docs/milestones/M08-partitions-groups-replay.md) |
| 9 | Failures, retry, DLQ | [M09](docs/milestones/M09-failures-retry-dlq.md) |
| 10 | Capstone + production topics | [M10](docs/milestones/M10-capstone.md) |
| 11 | Security: SASL/SCRAM + ACLs | [M11](docs/milestones/M11-security-sasl-acls.md) |
| 12 | Schema registry + Avro | [M12](docs/milestones/M12-schema-registry.md) |
| 13 | 3-broker cluster: replication, failover, quorum | [M13](docs/milestones/M13-multi-broker.md) |
| 14 | Transactional outbox vs dual write | [M14](docs/milestones/M14-outbox.md) |
| 15 | Consumer-lag monitoring + alerting (Prometheus) | [M15](docs/milestones/M15-lag-monitoring.md) |

## Quick start
```bash
cp .env.example .env
make check      # M1: tools
make up         # M2: start the stack and wait until it's ready
make app-build  # M4: build the Java app in Docker
scripts/app.sh produce-clicks --count 30
make connector  # M5: register Debezium; then make db-insert / db-update / db-delete
scripts/cdc-peek.sh orders
scripts/app.sh project --idle-exit-ms 3000   # M6: CDC -> sink read model (make sink-show)
make batch-topic && make handoff BATCH=nightly-001   # M7: job -> verified completion -> report (projector running)
make capstone   # M10: one order through every hop, with evidence
make down       # stop, keep data   (make clean = wipe all data)
```

Credentials in `.env.example` are demo-only. `.env` is gitignored.

## Quality checks and CI

Every pull request runs [`.github/workflows/ci.yml`](.github/workflows/ci.yml). Run the same checks locally:

| Check | Local command | What it does |
|---|---|---|
| Lint | `make lint` | Checkstyle on Java ([rules](app/config/checkstyle.xml)), ShellCheck on scripts, compose and connector JSON validation |
| Unit tests | `make test` | JUnit: CDC parsing, typed column access, CDC to business-event rules, CLI parsing |
| Mutation tests | `make mutation` | PIT mutates the tested logic and re-runs the tests. The build fails below **95%** killed (`pitest.threshold` in `app/pom.xml`). Report: `app/target/pit-reports/index.html` |
| Cluster test | `make app-build && make cluster-test` | [`scripts/cluster-test.sh`](scripts/cluster-test.sh): 3-node cluster, 12 assertions: leader killed mid-stream with no loss, `min.insync.replicas` with `acks=all` vs `acks=1`, ISR rejoin, controller failover |
| Integration test | `make up && make app-build && make e2e` | [`scripts/e2e-test.sh`](scripts/e2e-test.sh) runs 62 assertions against the real stack: snapshot, insert/update/delete through CDC, read model, notifications on two consumer groups, idempotent replay, batch completion handoff, producer/consumer with manual commits, poison record to DLQ and replay, SASL authentication and least-privilege ACLs, Avro CDC with schema-registry compatibility, transactional outbox vs dual write, lag metrics in Prometheus |

`make e2e` and `make lab-reset` return the lab to seed state (connector, topics, groups, sink, shop rows) without wiping volumes.

Changes go through a branch and a pull request. CI must pass before merging.

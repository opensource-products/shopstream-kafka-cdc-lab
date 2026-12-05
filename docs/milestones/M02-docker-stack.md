# Milestone 2: start the Docker stack and verify readiness

## 1. Concept

Four containers, one network. Containers reach each other by **service name**
(`kafka`, `mysql`, `connect`). Your Mac reaches them through **published ports**
on `localhost`.

```
 your Mac                         docker network "shopstream_default"
 ─────────                        ────────────────────────────────────────────
 localhost:9092  ───────────────► kafka      KRaft broker+controller  :29092 (internal) :9093 (controller)
 localhost:3307  ───────────────► mysql      shop DB (captured), sink DB (not captured)
 localhost:8083  ───────────────► connect    Kafka Connect + Debezium plugins ──► kafka:29092, mysql:3306
 localhost:8080  ───────────────► kafka-ui   web UI ──► kafka:29092, connect:8083
```

**Started vs ready.** "Container started" only means a process exists. Kafka
might still be loading its log, MySQL might still be running init scripts, and
Connect might still be scanning plugins. So every service has a **healthcheck
that does real work**, `depends_on: condition: service_healthy` orders startup,
and `scripts/wait-ready.sh` checks again from the outside.

### Why one combined KRaft node

| Role | Job | Here | Production |
|---|---|---|---|
| Controller | Holds cluster metadata (topics, partition leaders), elects leaders | Same process as the broker | 3 dedicated controllers (a quorum survives 1 loss) |
| Broker | Stores partitions, serves producers and consumers | 1 | 3+ (RF 3 survives 1 loss with `min.insync.replicas=2`) |

**Tradeoffs:** one container is cheap, fast to start, and easy to reason
about. The cost is no fault tolerance (broker down = Kafka down) and RF 1
everywhere (disk lost = data lost). You also never see leader elections or
ISR shrinking. Those are production topics (M10).

### Why two Kafka listeners

A client first contacts any address, receives the broker's **advertised**
address, then connects to that. Containers must be told `kafka:29092`; your
Mac must be told `localhost:9092`. One listener per network path solves this.
If you get it wrong, the classic symptom is: "connects, then hangs, or tries
to reach `kafka:29092` from my Mac".

## 2. Files changed

```
docker-compose.yml                    4 services, healthchecks, 2 named volumes (every setting commented)
docker/mysql/conf/binlog.cnf          binlog ON, row image FULL, GTID ON, 7-day binlog retention
docker/mysql/init/01-shop-schema.sql  customers, products, orders, order_items, invoices, batch_runs
docker/mysql/init/02-shop-seed.sql    5 customers, 6 products, 4 orders, 6 items, 2 invoices
docker/mysql/init/03-users.sh         debezium (least privilege) + shopapp users, from .env
docker/mysql/init/04-sink-schema.sql  sink DB: processed_events, order_state, summaries, notifications, reports
scripts/wait-ready.sh                 8 readiness checks from the host
Makefile                              up, ready, ps, logs, down, clean
```

### Pinned versions and why they fit together

| Image | Tag | Why |
|---|---|---|
| `apache/kafka` | `4.3.2` | Latest patch of 4.3. (4.4.0 is only weeks old.) |
| `quay.io/debezium/connect` | `3.6.4.Final` | Stable patch release. Bundles Kafka Connect **4.3.0**, the same minor line as the broker. |
| `mysql` | `8.4.11` | 8.4 is MySQL's LTS line and is supported by Debezium 3.6. |
| `ghcr.io/kafbat/kafka-ui` | `v1.5.1` | The maintained fork of the old provectus UI. |

Kafka clients and brokers are compatible in both directions across versions,
but matching minor versions avoids surprises. The Java app (M4) will also use
`kafka-clients` 4.3.x.

### Settings worth understanding

| Setting | Why |
|---|---|
| `KAFKA_*_REPLICATION_FACTOR: 1` | Internal topics default to RF 3. With one broker they can't be created, and consumer groups break. |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE: false` | Typos fail loudly. Topics are created deliberately (M3), or by Connect/Debezium through the Admin API. |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` | The first consumer gets partitions right away, instead of after a 3 s wait. |
| `CLUSTER_ID` | The KRaft metadata log is formatted with this id on first start. It must stay the same for an existing volume. |
| `binlog_row_image=FULL` | Debezium can fill `before` with every column. |
| `gtid_mode=ON` | Debezium resumes by GTID set, which is robust across binlog file rotation. |
| `binlog_expire_logs_seconds=604800` | If Debezium is offline longer than 7 days, its saved position is gone and it needs a new snapshot. |
| FKs `ON DELETE RESTRICT` | MySQL does **not** log cascaded deletes as row events, so CDC would miss them. |
| Debezium user grants | `SELECT` on `shop.*` only, plus the replication privileges. It can't read `sink`. |
| `_connect_configs/_offsets/_statuses` | Connect keeps its own state in Kafka. `_connect_offsets` will hold the binlog position (M5). |
| JSON converters with `schemas.enable=true` | Every record includes its schema. Verbose, but it shows the full event shape in M5. |
| MySQL healthcheck runs a TCP query on `sink.*` | `mysqladmin ping` passes while init is still running (temporary server, socket only). |

### Volumes: keeping vs wiping state

| Volume | Holds |
|---|---|
| `shopstream_kafka-data` | Topics, records, committed consumer offsets, Connect state and offsets, KRaft metadata |
| `shopstream_mysql-data` | `shop` and `sink` databases, **and the binlog files** |

- `make down`: containers are removed, **volumes are kept**. After `make up`, everything is where you left it.
- `make clean`: asks you to type `wipe`, then **deletes both volumes**. The next `make up` re-runs the MySQL init scripts and starts Kafka empty.

Wipe **both or neither**. If you wipe only Kafka, Debezium loses its offsets
and re-snapshots. If you wipe only MySQL, Kafka still holds Debezium's offset
for binlog positions that no longer exist.

## 3. Commands

```bash
make up
```

```bash
make ps
```

```bash
make down
```

```bash
make up
```

## 4. Expected output

`make up` takes about 50–90 s on first start (MySQL init dominates):

```
 Container shop-kafka Healthy
 Container shop-mysql Healthy
 Container shop-connect Healthy
 Container shop-kafka-ui Healthy
== Readiness checks (timeout 180s each) ==
  Kafka broker answers metadata           READY (2s)  kafka:29092 (id: 1 rack: null isFenced: false) -> (
  Kafka KRaft quorum has a leader         READY (1s)  LeaderId:               1
  MySQL init done (sink schema exists)    READY (0s)  customers=5
  MySQL binlog ROW + GTID on              READY (0s)  log_bin=1 format=ROW row_image=FULL gtid=ON
  MySQL debezium user can log in          READY (0s)  user=debezium@%
  Connect REST + MySQL plugin loaded      READY (0s)  "io.debezium.connector.mysql.MySqlConnector","type":"source","version":"3.6.4.Final"
  Connect internal topics exist           READY (2s)  _connect_configs/_offsets/_statuses
  Kafka UI up, cluster ONLINE (polled)    READY (0s)  "status":"ONLINE"

RESULT: stack is ready.  Kafka UI: http://localhost:8080   Connect: http://localhost:8083
```

`make ps` shows all four containers as `Up ... (healthy)`.

## 5. Inspect

```bash
docker exec shop-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

You'll see `__consumer_offsets` (it may appear only after a group first
commits), and the three `_connect_*` topics.

```bash
curl -s http://localhost:8083/ | python3 -m json.tool
```

This shows the Connect worker version (`4.3.0`) and Kafka cluster id.

```bash
docker exec -it shop-mysql mysql -uroot -p shop
```

Enter the `MYSQL_ROOT_PASSWORD` from `.env`, then try `SHOW TABLES;`,
`SHOW BINARY LOG STATUS;` and `SELECT @@gtid_executed;`.

Then open **http://localhost:8080**: *Brokers* shows 1 broker, *Topics* lists
the `_connect_*` topics, and *Kafka Connect* shows `debezium` with 0
connectors.

## 6. Exercise

1. Run `make down`, then `make up`. Run `SELECT COUNT(*) FROM shop.customers` and confirm it's still 5. Which volume kept it?
2. Run `docker exec shop-mysql sh -c 'ls /var/lib/mysql | grep mysql-bin'`. Then run any `UPDATE` in `shop` followed by `FLUSH BINARY LOGS;` and list the files again. What changed?
3. Run `docker stop shop-kafka`, then `make ready`. Which checks fail? Does Kafka UI notice? Refresh http://localhost:8080 every 15 s and time how long it takes to show the cluster offline. Then run `docker start shop-kafka` and `make ready` again. (Lesson: a dashboard is a polled snapshot. "Green on the dashboard" doesn't mean "up right now".)
4. Read `KAFKA_ADVERTISED_LISTENERS`. Explain why a container using `localhost:9092` would fail.

## 7. Troubleshooting

| Symptom | Check / fix |
|---|---|
| `port is already allocated` (9092/3307/8083/8080) | Run `lsof -nP -iTCP:<port> -sTCP:LISTEN`, then stop the other process or change the left-hand port in the compose file. |
| `shop-mysql` unhealthy for a long time | Run `make logs s=mysql`. Look for an init script error: SQL errors abort init. Fix the file, then `make clean` (init runs only on an empty volume). |
| Changed an init SQL file but nothing happened | Expected: init runs only on first start. Use `make clean` and then `make up`. |
| `shop-kafka` restarting, log says cluster id mismatch | `CLUSTER_ID` changed on an existing volume. Revert it, or `make clean`. |
| `shop-connect` unhealthy | Run `make logs s=connect`. Usually it can't reach `kafka:29092`, or it's short on memory. |
| A container exits with code 137 | Out of memory. The stack uses about 1.9 GiB, so give Docker Desktop at least 6 GiB. |
| `dependency failed to start` | One upstream healthcheck timed out. Run `make ps` to see which, then check its logs. |
| A check prints `DOWN ... is not running` | That container is stopped. `make ready` fails immediately rather than waiting. Run `docker start <name>` or `make up`. |
| Kafka UI still shows the cluster as online after Kafka stopped | Expected. The UI polls the cluster, and in this lab it took about 90 s to show it offline. Use the CLI for the truth. |
| `make clean` says "aborted" | You must type exactly `wipe`. |

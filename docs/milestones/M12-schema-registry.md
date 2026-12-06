# Milestone 12: schema registry, Avro, and compatibility rules

Step 2 of the M10 roadmap. In M6 and M9, a renamed column only showed up as
a **poison record at runtime**, deep in a consumer. A schema registry moves
that check to the **producer**, at the moment a new schema is registered.
This milestone also shows the limit of that check: *compatible* is not the
same as *correct*.

## 1. Concept

| Without a registry (M5–M11) | With a registry (M12) |
|---|---|
| Each JSON record carries its whole schema: **3,967 bytes** per order | Each record carries a schema **id**; the schema is stored once: **210 bytes** per order (about 19× smaller) |
| Any shape change just *happens*; consumers find out when they fail (M6, M9) | Every new version is checked against **compatibility rules** before anything is written |
| No history of how a topic's shape evolved | Every version is kept, so old records decode with the schema they were **written** with |

**How Avro CDC works here:** Debezium's Avro converter turns each row change
into Avro. On first use, it **registers** the schema with the registry and
gets back an id. Each record is then just *magic byte + schema id + binary
data*. A consumer's deserializer looks the id up in the registry (and caches
it) and decodes. That's why the registry must **never forget** a version.

**Compatibility levels** (checked when a new version is registered):

| Level | A new schema must be able to… | Safe change examples |
|---|---|---|
| `BACKWARD` (common default) | read data written with the **previous** schema | add an optional field (with a default); remove a field |
| `FORWARD` | have its data readable by the **previous** schema | remove an optional field; add a field |
| `FULL` | both | add or remove *optional* fields only |
| `*_TRANSITIVE` | the same, against **all** previous versions, not just the last | |
| `NONE` | anything goes | |

Avro's reading rules: fields the reader doesn't know are **dropped**; fields
the writer didn't send take the **reader's default**; types may only widen
(int → long → double). Anything else is incompatible.

### What this milestone adds

| Piece | What |
|---|---|
| `registry` service | **Apicurio Registry 3.3.4** (Apache 2.0) on `localhost:8081`. Storage is `kafkasql`: schemas live in the Kafka topic `kafkasql-journal` on our persistent volume, not in memory. A restart forgetting schemas would make old records undecodable. |
| Connect | `ENABLE_APICURIO_CONVERTERS=true` puts the Apicurio Avro converter 3.2.5 (bundled in the Debezium image) on the plugin path. The worker **default stays JSON**, so `shop-mysql` (M5) is unchanged. |
| `shop-mysql-avro` connector | Same database, `topic.prefix=shop.avro`, tables `customers` and `orders`, key and value converted with `AvroConverter` + the registry |
| `avro-print` | A Java consumer using Apicurio's `AvroKafkaDeserializer` (the **same 3.2.5** version as the converter). `--compare` shows the size difference; `--reader-version N` decodes the way a consumer built against schema *N* would |
| `scripts/registry.sh` | `list`, `versions`, `fields`, `rule-global`, `rule` (per artifact), `rules`, `reset` |

Debezium registers several **artifacts** per topic: `<topic>-key`,
`<topic>-value` (the envelope), and the shared nested types it references,
`<topic>.Value` (the row) and `io.debezium.connector.mysql.Source`.
Row-level changes show up as new versions of **`<topic>.Value`**.

## 2. Files changed

```
docker-compose.yml                      + registry service (kafkasql storage, health on :9000); Connect: Apicurio converters, depends on registry
connect/shop-mysql-avro-connector.json  the Avro connector
scripts/connector.sh                    CONNECTOR=avro selects the Avro connector (register/status/restart/reset ...)
scripts/registry.sh                     inspect schemas and versions, set compatibility rules
app/pom.xml                             + apicurio-registry-avro-serde-kafka 3.2.5 (matches the converter); AvroPrinter under PIT
app/src/main/java/lab/shop/avro/AvroPrinter.java   `avro-print` (--compare, --reader-version)
app/src/test/java/lab/shop/avro/AvroPrinterTest.java   the silent-default lesson as a unit test
scripts/wait-ready.sh, lab-reset.sh, e2e-test.sh       registry readiness; reset Avro connector + schemas; step 12 (5 assertions)
Makefile                                avro-connector, schemas
```

Apply once (data kept):

```bash
docker compose up -d --wait
```

```bash
make app-build
```

```bash
make connector
```

```bash
make avro-connector
```

`make connector` (the JSON connector) is needed for `--compare`.

## 3. Experiments (real output)

### 3.1 Schemas registered automatically; Avro is about 19× smaller

```bash
make schemas
```

```bash
scripts/registry.sh fields shop.avro.shop.orders.Value
```

```bash
scripts/app.sh avro-print --compare shop.cdc.shop.orders
```

```
event.block                                   latest v1
io.debezium.connector.mysql.Source            latest v1
shop.avro.shop.customers-key / -value / .Value latest v1
shop.avro.shop.orders-key / -value / .Value    latest v1

id: long   customer_id: long   status: string   total_amount: string   currency: string   created_at: string   updated_at: string

p0@0  key={"id": 1001}  op=r  before=null  after={"id": 1001, "customer_id": 1, "status": "PAID", "total_amount": "119.49", ...}
4 records, average value size 210 bytes
compare: shop.cdc.shop.orders has 4 records, average value size 3967 bytes (JSON with embedded schema)
```

### 3.2 A compatible change: a new version, everyone keeps working

```bash
scripts/registry.sh rule-global BACKWARD
```

```bash
docker exec shop-mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot shop -e "ALTER TABLE orders ADD COLUMN gift_note VARCHAR(100) NULL; UPDATE orders SET gift_note=\"Happy birthday\" WHERE id=1001;"'
```

```bash
scripts/registry.sh versions shop.avro.shop.orders.Value
```

```
v1  globalId=7
v2  globalId=9          gift_note: null|string   (optional, default null -> BACKWARD-compatible)
avro task: RUNNING
```

### 3.3 "Compatible" is not "correct": a rename passes and silently loses data

```bash
docker exec shop-mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot shop -e "ALTER TABLE orders RENAME COLUMN total_amount TO amount; UPDATE orders SET status=\"SHIPPED\" WHERE id=1001;"'
```

**The registry accepted it as v3, and the connector kept running.** Why?

```
v2: {"name":"total_amount","type":"string","default":"0.00"}
v3: {"name":"amount",      "type":"string","default":"0.00"}
```

Debezium copies the SQL `DEFAULT 0.00` into the Avro schema, so a rename
looks like "remove a field with a default, add a field with a default".
`BACKWARD`, and even `FULL`, allow that. Now look at a new record through
the eyes of a consumer that still uses v2:

```bash
scripts/app.sh avro-print --reader-version 2
```

```
p0@2  op=u  after(as reader)={"id": 1001, ..., "status": "PAID",    "total_amount": "119.49", ...}   <- before the rename
p0@3  op=u  after(as reader)={"id": 1001, ..., "status": "SHIPPED", "total_amount": "0.00",   ...}   <- after: WRONG, silently
```

No error, just wrong money. Compatibility rules check that a schema can be
**read**, not whether its **meaning** is preserved. Renames need a
deliberate process: *expand and contract*. Add `amount`, dual-write and
backfill, migrate consumers, then drop `total_amount`. It needs data
contracts and review, not only a rule. The same lesson is pinned down in
`AvroPrinterTest.renamedFieldIsReadAsTheDefaultByAnOldConsumer`.

### 3.4 An incompatible change: blocked at the source

`customers.marketing_opt_in` is `TINYINT(1)`, an Avro `int`. Change it to
text:

```bash
docker exec shop-mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot shop -e "ALTER TABLE customers MODIFY marketing_opt_in VARCHAR(5) NOT NULL DEFAULT \"no\"; UPDATE customers SET marketing_opt_in=\"yes\" WHERE id=1;"'
```

```bash
CONNECTOR=avro scripts/connector.sh status
```

```bash
docker logs shop-registry 2>&1 | grep createArtifact | tail -1
```

```
Avro connector task: FAILED
registry: Incompatible artifact: shop.avro.shop.customers.Value [AVRO], ...
          [reader type: STRING not compatible with writer type: INT at /fields/4/type]
JSON connector: RUNNING        (it has no registry; downstream consumers would meet this at runtime)
```

The producer **stopped before writing** anything incompatible. No consumer
ever sees a record it can't read. (You can check a schema without
registering it: `POST .../versions?dryRun=true`, which e2e step 12 does.)

### 3.5 Recovering takes a decision

Restarting the task alone fails again, because the binlog already contains
rows in the new shape. Someone has to decide, so override the rule **for
this one artifact**, let the change through, and restore the rule:

```bash
scripts/registry.sh rule shop.avro.shop.customers.Value NONE
```

```bash
CONNECTOR=avro scripts/connector.sh restart
```

```bash
scripts/registry.sh rule shop.avro.shop.customers.Value delete
```

```bash
scripts/registry.sh rules
```

```
COMPATIBILITY = NONE        -> task RUNNING, customers.Value v2 registered
rule deleted                -> global: BACKWARD applies again
```

The artifact rule overrides the global one. Use this only together with
telling every consumer team. After reverting the lab's columns, the registry
**reused v1** instead of creating new versions: identical content gets the
same version.

## 4. Inspect

| What | How |
|---|---|
| All schemas, latest versions | `make schemas` |
| Version history / fields | `scripts/registry.sh versions <artifact>`, `scripts/registry.sh fields <artifact> [v]` |
| Rules | `scripts/registry.sh rules` |
| Registry UI | http://localhost:8081 (Apicurio UI and REST: `/apis/registry/v3`) |
| Registry storage | `scripts/kafka.sh topics --list \| grep kafkasql` |
| Why a registration failed | `docker logs shop-registry 2>&1 \| grep 'createArtifact' \| tail -3` |
| Decoded Avro records | `scripts/app.sh avro-print [--topic shop.avro.shop.customers]` |
| CI coverage | `make e2e`, step 12 |

## 5. Exercise

1. Which compatibility level would have rejected the rename in 3.3? (Hint: none of them, as long as both fields have defaults.) What process prevents it instead?
2. Set the global rule to `FORWARD`, then add a nullable column. Accepted or rejected? Then remove a nullable column. Explain both outcomes.
3. Why must the registry's storage be durable? Describe exactly what breaks if it forgets all schemas and the connector re-registers them with new ids.
4. Plan the expand/contract migration from `total_amount` to `amount` step by step, including when each consumer switches and when the old column may be dropped.
5. Debezium registered `io.debezium.connector.mysql.Source` as its own artifact. What happens to every topic's value schema when you upgrade Debezium and the Source block gains a field?

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `registry` unhealthy / Connect won't start | The registry's health endpoint is on the **management port 9000** (`/health/ready`), not 8080. Check with `docker logs shop-registry`. |
| Avro connector task FAILED with `ProblemDetails` | That's a registry rejection. The real reason is in `docker logs shop-registry \| grep createArtifact`. See 3.5. |
| `avro-print`: `can't fetch ... from the registry` | Wrong artifact or version. Check `scripts/registry.sh versions shop.avro.shop.orders.Value`. |
| Records can't be decoded after a registry reset | Their schema ids no longer exist. Reset the Avro connector too (`CONNECTOR=avro scripts/connector.sh reset`), as `lab-reset` does. |
| Java and Connect disagree on the wire format | Keep `apicurio.version` in `app/pom.xml` equal to the converter version bundled in the Debezium image (3.2.5 for 3.6.4.Final). |
| `Referencing column ... incompatible` when altering `orders.customer_id` | MySQL blocks type changes on foreign-key columns. Use a column without a foreign key (3.4 uses `marketing_opt_in`). |

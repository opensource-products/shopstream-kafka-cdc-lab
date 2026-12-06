# Milestone 11: security, with SASL/SCRAM authentication and ACLs

Step 1 of the M10 roadmap: give each service **its own identity**, and allow
it to do **only what it needs**. You'll watch the projector fail without
permissions and succeed with them.

## 1. Concept

| Question | Mechanism | In this lab |
|---|---|---|
| **Who are you?** (authentication) | SASL with **SCRAM-SHA-512**: a challenge-response protocol, so the password never crosses the wire. The broker stores only a salted hash plus an iteration count. | Users `admin`, `projector`, `notifier`, `reader` |
| **What may you do?** (authorization) | **ACLs** checked by the broker's `StandardAuthorizer` on **every** request: principal + operation + resource (topic, group, cluster) | `scripts/kafka-security.sh grant <service>` |
| **Can anyone read the traffic?** (encryption) | TLS (`SASL_SSL`) | **Not here:** `SASL_PLAINTEXT` authenticates but doesn't encrypt |

**The default is deny.** With `allow.everyone.if.no.acl.found=false`, a
correctly authenticated user with no ACLs can do **nothing**: it can't even
*see* that topics exist.

### Listeners after M11

| Listener | Address | Protocol | Identity | Used by |
|---|---|---|---|---|
| INTERNAL | `kafka:29092` | PLAINTEXT | `User:ANONYMOUS` | Connect, Kafka UI, CLI, milestones 1–10, CI |
| EXTERNAL | `localhost:9092` | PLAINTEXT | `User:ANONYMOUS` | your Mac |
| CONTROLLER | `kafka:9093` | PLAINTEXT | `User:ANONYMOUS` | KRaft |
| **SECURE** | `kafka:29094` | **SASL_PLAINTEXT** | **the SCRAM user** | `KAFKA_USER=<user> scripts/app.sh …` / `scripts/kafka.sh …` |

> **The lab trade-off, stated plainly:** `super.users = User:ANONYMOUS;User:admin`.
> Anyone on the PLAINTEXT listeners is therefore all-powerful. That keeps
> milestones 1–10 and CI working unchanged, by treating the Docker network as
> a "trusted network". **In production there is no anonymous listener:**
> Connect, Kafka UI and every tool authenticate as their own user (over TLS)
> and get only their own ACLs.

### Least privilege per service

| Service | Granted | Not granted (so DENIED) |
|---|---|---|
| `projector` | Read `shop.cdc.shop.{orders,customers,invoices}`; Read group `projector`; Write + Read `shop.dlq`; Read group `projector-dlq-replay` | everything else: clickstream, writing CDC topics, other groups, creating or deleting topics |
| `notifier` | Read `shop.cdc.shop.orders`; Read group `notifier`; Write `shop.app.notifications` and `shop.dlq` | everything else |
| `reader` | Read `shop.app.clickstream`; Read groups with the **prefix** `reader-` | other topics; groups outside `reader-*` |

A consumer needs Read on the **topic** *and* Read on its **group**. Read
implies Describe. A *prefixed* ACL (`--resource-pattern-type prefixed`)
covers a family of names.

### How the app connects

Every Kafka client in the app (12 places: consumers, producers, admin) now
takes its settings from **one** method, `AppConfig.kafkaClientProperties()`,
so no client can skip authentication. With `KAFKA_SASL_USERNAME` set it adds:

```
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="projector" password="…";
```

Two hardening details came out of this milestone:
- **`AppConfig.toString()` now masks passwords.** A Java record's generated `toString()` prints *every* field, so `log.info("{}", config)` would have leaked the sink password. That bug existed before M11.
- **Credentials are validated.** A `"` or `\` in a password would break, or inject into, the JAAS line, so it's rejected at startup.

**Failure classification:** `SaslAuthenticationException` and
`TopicAuthorizationException` are **FATAL**, not transient (M9). Retrying a
wrong password or a missing permission won't fix anything; a human must.

## 2. Files changed

```
docker-compose.yml                       + SECURE listener (SASL_PLAINTEXT, SCRAM-SHA-512), StandardAuthorizer, super.users
app/src/main/java/lab/shop/config/AppConfig.java   kafkaClientProperties(), kafkaPrincipal(), SASL validation, masked toString()
app/src/main/java/lab/shop/**                     all 12 Kafka clients use kafkaClientProperties()
app/src/main/java/lab/shop/kafka/PollLoop.java   logs "as User:projector (SASL/SCRAM)"
app/src/test/java/lab/shop/config/AppConfigTest.java   SASL properties, validation, password masking, requireSink
scripts/kafka-security.sh                users | grant | revoke | acls | whoami
scripts/app.sh, scripts/kafka.sh         KAFKA_USER=<user> -> SECURE listener as that user (KAFKA_PASSWORD optional)
scripts/lab-reset.sh                     restores seed VALUES too (orders, products, phones), not just seed rows
scripts/e2e-test.sh                      + step 11 (wrong password, deny, grant, allow, least privilege)
Makefile, app/pom.xml                    kafka-users, kafka-acls; AppConfig under mutation testing
```

Apply the broker change once. It keeps your data; Connect and the UI are
unaffected.

```bash
docker compose up -d --wait kafka
```

```bash
make app-build
```

```bash
make kafka-users
```

`make kafka-users` creates the users with **demo-only** passwords
`demo-<user>-pw`.

## 3. Experiments (real output)

### A. Wrong password: authentication fails

```bash
KAFKA_USER=projector KAFKA_PASSWORD=wrong-pw scripts/app.sh project --idle-exit-ms 3000
```

```
[projector] subscribed to [...] as User:projector (SASL/SCRAM) ...
NetworkClient  Connection to node -1 (kafka/172.22.0.2:29094) failed authentication due to:
               Authentication failed during authentication due to invalid credentials with SASL mechanism SCRAM-SHA-512
[projector] FAILED ...: org.apache.kafka.common.errors.SaslAuthenticationException: Authentication failed ...
exit code 1
```

### B. Right password, no ACLs: authorization fails

```bash
KAFKA_USER=projector scripts/app.sh project --idle-exit-ms 3000
```

```bash
KAFKA_USER=projector scripts/kafka.sh topics --list
```

```
metadata response ... {shop.cdc.shop.customers=TOPIC_AUTHORIZATION_FAILED, ...}
[projector] FAILED ...: TopicAuthorizationException: Not authorized to access topics: [shop.cdc.shop.customers, ...]
exit code 1
```

`topics --list` prints an **empty list**: without Describe, topics are
invisible.

### C. Grant least privilege: it works

```bash
scripts/kafka-security.sh grant projector
```

```bash
KAFKA_USER=projector scripts/app.sh project --idle-exit-ms 3000
```

```bash
KAFKA_USER=projector scripts/kafka.sh topics --list
```

```
  ADD User:projector --topic shop.cdc.shop.orders --operation Read
  ... (7 ACLs)
[projector] subscribed ... as User:projector (SASL/SCRAM)
[projector] partitions assigned [shop.cdc.shop.customers-0, ...]
orders p2@2 u -> order 1002 PLACED->SHIPPED; customer 2 summary{orders=1, ltv=249.00}

shop.cdc.shop.customers shop.cdc.shop.invoices shop.cdc.shop.orders shop.dlq      <- exactly its topics
```

### D. Least privilege actually holds

```
projector: read shop.app.clickstream (not granted)          DENIED
projector: write a fake CDC event into shop.cdc.shop.orders  DENIED
projector: create a topic                                    DENIED
projector: delete the orders CDC topic                       DENIED
projector: consume orders with a different group 'stolen'    DENIED
reader:    read clickstream as group reader-analytics        allowed (prefixed group ACL)
reader:    read clickstream as group other                   DENIED
```

Try it yourself, for example:

```bash
KAFKA_USER=projector scripts/kafka.sh console-consumer --topic shop.app.clickstream --group projector --max-messages 1 --timeout-ms 8000
```

### E. Revoking access from a running service

```bash
KAFKA_USER=projector INSTANCE=SEC scripts/app.sh project
```

Leave it running, then in another terminal:

```bash
scripts/kafka-security.sh revoke projector
```

Then make any change to `orders`:

```
[projector] FAILED, offsets for the current batch NOT committed (will be re-delivered):
            TopicAuthorizationException: Not authorized to access topics: [shop.cdc.shop.orders]
```

The revocation applies on the **next request**; there's no session to wait
out. Nothing is committed, so re-granting and restarting resumes exactly
where it stopped.

Re-grant afterwards:

```bash
scripts/kafka-security.sh grant projector
```

## 4. Inspect

| What | How |
|---|---|
| All ACLs | `make kafka-acls` |
| A user's credential (never the password) | `scripts/kafka-security.sh whoami projector` → `SCRAM-SHA-512=iterations=8192` |
| What a user can see | `KAFKA_USER=reader scripts/kafka.sh topics --list` |
| Who a service connects as | its log line: `subscribed to [...] as User:projector (SASL/SCRAM)` |
| Broker security settings | `scripts/kafka.sh configs --entity-type brokers --entity-name 1 --describe --all \| grep -E "authorizer\|sasl\|super.users"` (secrets show as `null`, `sensitive=true`) |
| CI coverage | `make e2e`, step 11 (7 assertions) |

## 5. Exercise

1. Write the ACLs the `email-sender` group needs (topic, group, sink? DLQ?), grant them with `scripts/kafka.sh acls --add …`, and run `KAFKA_USER=… scripts/app.sh send --channel email`. What fails first if you forget the group ACL?
2. Why is SCRAM better than SASL/PLAIN here, and why is `SASL_PLAINTEXT` still not good enough for production?
3. The PLAINTEXT listeners make `ANONYMOUS` a super user. List three things an attacker on the Docker network could do. What would you change first?
4. Connect currently writes CDC topics as `ANONYMOUS`. Design its user and ACLs: it needs its three internal topics, the `shop.cdc.*` topics (prefixed), schema history, and topic creation. Which permission is the most dangerous, and how would you limit it?
5. Rotate the projector's password without downtime. (Hint: SCRAM supports several credentials; think about the order of steps across broker and client.)

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `failed authentication due to: ... invalid credentials` | Wrong or missing user: run `make kafka-users`. If you used `KAFKA_PASSWORD` when creating the user, pass the same one. |
| `TopicAuthorizationException` / `GroupAuthorizationException` | No ACL for that topic or group. Run `make kafka-acls`, then `scripts/kafka-security.sh grant <service>`. A consumer needs **both** the topic and the group ACL. |
| `topics --list` is empty as a SASL user | No Describe/Read ACL on any topic: expected for a user without grants. |
| Connection to `kafka:29094` refused | Kafka wasn't recreated with the M11 config: run `docker compose up -d --wait kafka`. |
| Only the first ACL was added (custom scripts) | `docker exec -i` in a `while read` loop eats the loop's stdin. Give each command `</dev/null` (see `kafka-security.sh`). |
| `CONFIG ERROR: KAFKA_SASL_PASSWORD must not contain double quotes or backslashes` | Choose a password without `"` or `\` (they would break the JAAS line). |

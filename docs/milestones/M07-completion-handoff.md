# Milestone 7: completion signal and handoff to a one-shot job

## 1. Concept

### Kafka can't tell you "it's finished"

A Kafka topic is an **unbounded** log. Nothing in Kafka says "the nightly
invoice job is done". It also doesn't launch a consumer when a database job
finishes. If the next job (a report) runs too early, it reports on half the
data. Here are the usual guesses, and why each one fails:

| Guess | Why it's wrong |
|---|---|
| "The topic has been quiet for 30 s" (M6's `--idle-exit-ms`) | A slow job, a paused connector, or a GC pause also looks quiet. |
| "Consumer lag is 0" | Lag 0 means "caught up with what has **arrived so far**", not "the job wrote everything". The rest may still be in MySQL, or in Debezium. |
| "The job's process exited" | Only the job's host knows that, and its DB writes still have to travel binlog → Debezium → Kafka → your consumer. |
| "Wait 10 minutes" | That's either too slow or too short, and you won't know which. |

**Only the producer of the data knows when it's complete, so it must say so.**
Then the consumer side must check that **it** has processed everything the
signal covers.

### The design in this lab

```
  invoice job (scripts/invoice-batch.sh)
    tx 1: batch_runs(nightly-001, RUNNING)
    tx 2: INSERT invoices ... ; batch_runs → COMPLETED, expected_count = N     ← ONE transaction
                │                                  │
                ▼ binlog → Debezium                ▼
     shop.cdc.shop.invoices              shop.cdc.shop.batch_runs
                │                                  │
        [projector]  → sink.invoice_ledger         │
                │            ▲ count rows          │
                │            │ per batch           │
                └──────► [wait-batch --batch-id nightly-001] ◄┘
                               phase 1: see COMPLETED (or FAILED) + expected_count
                               phase 2: wait until ledger has expected_count rows for the batch
                               phase 3: publish BatchCompleted → shop.app.batch-completed
                                                                       │
                                               [report --batch-id nightly-001]  (one-shot)
                                               bounded read: is there a BatchCompleted for it?
                                               yes → compute → upsert sink.report_runs → exit 0
                                               no  → refuse, exit 3
```

Why each piece is there:

- **Signal in the same transaction as the data.** The `COMPLETED` row and the
  invoices commit together. A completed signal without its invoices, or
  invoices with no signal, can't exist. (This is the *transactional outbox*
  idea at small scale.)
- **`expected_count` in the signal.** Debezium writes invoices and batch_runs
  to **different topics**, and Kafka doesn't order across topics, so the
  COMPLETED event can reach `wait-batch` before the projector has seen the
  invoices. Counting processed rows makes this correct whatever the arrival
  order. "Lag = 0" wouldn't.
- **An explicit handoff event.** The report doesn't re-check the pipeline. It
  trusts one fact, "batch X was verified complete at T", on a **compacted**
  topic keyed by batch id. Any number of downstream jobs can use the same
  event, and an orchestrator (Airflow, Argo, cron) can just run
  `wait-batch && report`.
- **A bounded read in the report.** `report` assigns all partitions, records
  the end offsets **at start**, reads up to them, and stops. That's how you
  read "everything so far" from Kafka and then exit, which a `subscribe()`
  loop never does.
- **Exit codes** are the contract with whatever runs these commands:

| Command | 0 | 3 | 4 | 5 |
|---|---|---|---|---|
| `wait-batch` | Verified and handed off | The job reported FAILED | Timed out (no signal, or processing incomplete) | n/a |
| `report` | Report written | No handoff event for that batch | n/a | Ledger no longer matches the handoff count |

### Reruns and failures

| Situation | Behaviour |
|---|---|
| Reuse a batch id | `invoice-batch.sh` refuses (primary key): a batch id names **one** run forever. |
| Job fails (`--fail`) | Its invoice transaction rolls back and the row becomes `FAILED`. `wait-batch` exits 3 at once, and `report` refuses. Rerun the job with a **new** id. |
| Projector down when the job finishes | `wait-batch` sees COMPLETED, waits at `0/N`, then exits 4 with a hint. Start the projector and rerun `wait-batch`: it succeeds and nothing is lost. |
| `wait-batch` run twice | Publishes the same key again. Compaction keeps the latest, so it's harmless. |
| `report` run twice | Upserts the same `report_runs` row ("re-run: same row updated, not duplicated"). |
| `wait-batch` started **before** the job | Waits for the topic, then for RUNNING, then COMPLETED. This is the normal orchestrator order. |

## 2. Files changed

```
scripts/invoice-batch.sh                         the upstream job: invoices + COMPLETED/FAILED signal (--fail)
app/src/main/java/lab/shop/batch/BatchCompleted.java   the handoff event
app/src/main/java/lab/shop/batch/BatchWaiter.java      `wait-batch`: signal → verify → handoff (exit 0/3/4)
app/src/main/java/lab/shop/batch/SalesReport.java      `report`: bounded read → refuse or compute → upsert
app/src/main/java/lab/shop/projector/OrderProjector.java   + invoices CDC → sink.invoice_ledger
app/src/main/java/lab/shop/sink/Sink.java          + creates invoice_ledger if missing
app/src/main/java/lab/shop/Main.java               + wait-batch, report
docker/mysql/init/04-sink-schema.sql               + invoice_ledger (fresh stacks)
Makefile                                           batch-topic, invoice-batch, handoff; sink-reset covers new tables
```

## 3. Commands and expected output

Prerequisites: the stack is ready, `make app-build` has run, the connector
is registered (`make connector`), and you have a clean sink
(`make sink-reset`).

### 3.1 Setup

```bash
make batch-topic
```

Then, in its own terminal, start the projector and leave it running:

```bash
scripts/app.sh project
```

It projects the 2 seed invoices (batch `NULL`) into `invoice_ledger`.

### 3.2 The whole chain in one command

```bash
make handoff BATCH=nightly-001
```

```
batch 'nightly-001': RUNNING ... (working)
| nightly-001 | COMPLETED |              2 | 2026-12-05 14:41:52.978 |
INFO  BatchWaiter    Waiting for batch 'nightly-001' (timeout 120 s)
INFO  BatchWaiter      batch_runs p2@0: batch 'nightly-001' status=RUNNING
INFO  BatchWaiter      batch_runs p2@1: batch 'nightly-001' status=COMPLETED
INFO  BatchWaiter    Phase 1 OK: source says batch 'nightly-001' COMPLETED at ... with expected_count=2
INFO  BatchWaiter      invoice_ledger: 2/2 invoices of batch 'nightly-001' processed
INFO  BatchWaiter    Phase 2 OK: invoice_ledger has 2/2 invoices for batch 'nightly-001'
INFO  BatchWaiter    Phase 3 OK: published BatchCompleted to shop.app.batch-completed -> downstream may start ...
INFO  SalesReport    Handoff found: batch 'nightly-001' verified at ... with 2 invoices
INFO  SalesReport    REPORT batch 'nightly-001': 2 invoices, total 417.95 -> sink.report_runs
```

Orders 1002 (249.00) and 1003 (168.95) had no invoices, which gives 417.95.
In the projector terminal you'll see:

```
invoices p0@2 c -> invoice 4 (INV-nightly-001-1003, batch=nightly-001) in ledger
invoices p2@0 c -> invoice 3 (INV-nightly-001-1002, batch=nightly-001) in ledger
```

`make handoff` runs three commands with `&&` semantics: if `wait-batch`
fails, `report` doesn't run.

### 3.3 The orchestrator order: start waiting first

```bash
scripts/app.sh wait-batch --batch-id nightly-002 --timeout-sec 120
```

While it waits, in another terminal (`db-insert` creates order 1005, so
there's something to invoice):

```bash
make db-insert
```

```bash
make invoice-batch BATCH=nightly-002
```

The waiter logs RUNNING, then COMPLETED with `expected_count=1`, then
`1/1`, then `Phase 3 OK`, and exits 0. Then:

```bash
scripts/app.sh report --batch-id nightly-002
```

That gives `REPORT batch 'nightly-002': 1 invoices, total 338.99`.

### 3.4 Failure: downstream processing is down

Stop the projector (Ctrl-C in its terminal). Then add a new, un-invoiced
order and run the job:

```bash
scripts/db.sh -e "INSERT INTO orders (id, customer_id, status, total_amount) VALUES (1007, 3, 'PLACED', 75.50)"
```

```bash
make invoice-batch BATCH=nightly-003
```

```bash
scripts/app.sh wait-batch --batch-id nightly-003 --timeout-sec 15; echo "exit=$?"
```

```
Phase 1 OK: source says batch 'nightly-003' COMPLETED ... with expected_count=1
  invoice_ledger: 0/1 invoices of batch 'nightly-003' processed
ERROR TIMEOUT: ledger has 0/1 invoices for batch 'nightly-003'. Is the projector running? (scripts/app.sh project)
exit=4
```

The report must refuse:

```bash
scripts/app.sh report --batch-id nightly-003; echo "exit=$?"
```

That prints `No BatchCompleted event ... Refusing` and `exit=3`.

**Recover:** start the projector again (`scripts/app.sh project`), then
rerun the waiter and the report:

```bash
scripts/app.sh wait-batch --batch-id nightly-003
```

```bash
scripts/app.sh report --batch-id nightly-003
```

The waiter goes from `0/1` to `1/1` and hands off, and the report runs.
Nothing was lost: the CDC events waited in Kafka for the projector.

### 3.5 Failure: the job itself fails

```bash
scripts/db.sh -e "INSERT INTO orders (id, customer_id, status, total_amount) VALUES (1006, 2, 'PLACED', 59.00)"
```

```bash
scripts/invoice-batch.sh nightly-004 --fail
```

```bash
scripts/app.sh wait-batch --batch-id nightly-004; echo "exit=$?"
```

```
| nightly-004 | FAILED |              0 | ... |
  batch_runs p0@0: batch 'nightly-004' status=RUNNING
  batch_runs p0@1: batch 'nightly-004' status=FAILED
ERROR Batch 'nightly-004' FAILED at the source: nothing to hand off. Fix and re-run the job with a NEW batch id.
exit=3
```

```bash
scripts/db.sh -e "SELECT COUNT(*) FROM invoices WHERE batch_id='nightly-004'"
```

That returns `0`, because the rollback removed them. Rerun the job as
`nightly-005` (without `--fail`) to invoice order 1006.

### 3.6 Reruns are safe

```bash
scripts/app.sh report --batch-id nightly-001
```

That prints `REPORT batch 'nightly-001': 2 invoices, total 417.95 -> sink.report_runs (re-run: same row updated, not duplicated)`.

```bash
scripts/invoice-batch.sh nightly-001
```

That prints `batch 'nightly-001' already exists: use a new batch id for a new run` and exits 1.

## 4. Inspect

| What | How |
|---|---|
| Source signal rows | `scripts/db.sh -e "SELECT * FROM batch_runs"` |
| The signal as CDC | `scripts/cdc-peek.sh batch_runs` |
| Handoff events | `scripts/kafka.sh console-consumer --topic shop.app.batch-completed --from-beginning --timeout-ms 3000 --formatter-property print.key=true` |
| Ledger per batch | `DB=sink scripts/db.sh -e "SELECT batch_id, COUNT(*), SUM(amount) FROM invoice_ledger GROUP BY batch_id"` |
| Report results | `DB=sink scripts/db.sh -e "SELECT * FROM report_runs"` |
| Handoff topic config (compacted) | `scripts/kafka.sh topics --describe --topic shop.app.batch-completed` |

`wait-batch` and `report` use `assign()` with **no group id**. They're
read-only scans, so they commit nothing and leave no consumer groups behind.
Check with `scripts/kafka.sh consumer-groups --list`.

## 5. Exercise

1. Why must `UPDATE batch_runs SET status='COMPLETED'` be in the **same** transaction as the invoice inserts? Describe a crash that breaks the pipeline if it's a separate transaction after them.
2. Change `wait-batch` phase 2 (mentally) to "wait until the projector group's lag is 0". Describe an interleaving where that passes while the ledger is still missing an invoice.
3. A job inserts 10,000 invoices. The projector crashes after 6,000, restarts, and re-reads 500 already-applied events. What does the ledger count show during and after, and why is `expected_count` still met exactly?
4. Add a second downstream job (a "finance export") that needs the same completion. What does it read, and what must it **not** do?
5. What would you put in the handoff event so a downstream job can detect that the batch was **changed after** completion (exit code 5 is a hint)?

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `wait-batch` logs `shop.cdc.shop.batch_runs doesn't exist yet` and times out | No batch has ever run since the connector was registered (or reset). Run the job. |
| Phase 1 times out although the job printed COMPLETED | Check the connector: `scripts/connector.sh status`. Is `batch_runs` in `table.include.list`? |
| Phase 2 stuck at `0/N` | The projector isn't running, or it isn't subscribed to invoices (rebuild: `make app-build`). |
| Phase 2 shows more than N | Someone inserted invoices with this batch id outside the job. Batch ids must be unique to one run. |
| `report` exit 3 even though `wait-batch` succeeded | Wrong `--batch-id`, or the handoff topic was deleted or recreated. |
| `UNKNOWN_TOPIC_OR_PARTITION ... shop.app.batch-completed` | Run `make batch-topic`. |
| `expected_count = 0` | Nothing needed invoicing: all non-cancelled orders already have invoices. Add an order first (`make db-insert`). |
| `invoice-batch.sh` usage error | The batch id must be 1–20 characters from `A-Z a-z 0-9 . _ -`. |

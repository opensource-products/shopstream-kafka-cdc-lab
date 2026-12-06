# Milestone 15: consumer-lag monitoring and alerting

The last step of the M10 roadmap. Every failure in this lab eventually shows
up as **consumer lag**: a stopped projector (M6), a rebalance loop (M8),
records stuck in retries (M9), a lost broker (M13). Lag is the single most
useful Kafka health signal, if you measure it the right way.

## 1. Concept

### Lag in messages vs lag in time

| | Lag in **messages** (`end offset − committed`) | Lag in **seconds** (age of the oldest unread record) |
|---|---|---|
| Easy to get | yes, from offsets alone | needs the timestamp of the record at the committed offset |
| Means the same everywhere? | **no**: 1,000 messages is milliseconds on a busy topic and days on a quiet one | **yes**: "we're 90 s behind" means the same for every topic |
| Compare with an SLA ("notifications within 1 min") | no | **yes** |
| Compare with retention (M8 exp. 5: unread data deleted) | no | **yes**: alert long before lag reaches `retention.ms` |

So **alert on seconds**, and use messages to see throughput and backlog.

### What this milestone adds

| Piece | What |
|---|---|
| `lag-exporter` (Java) | A small Prometheus exporter. Every 5 s it lists consumer groups (Admin API), reads committed offsets and end offsets, and for each lagging partition seeks a **group-less** consumer to the committed offset to read that record's timestamp. Serves `kafka_consumergroup_lag_messages`, `kafka_consumergroup_lag_seconds`, `lag_exporter_scrape_duration_seconds`, `lag_exporter_last_scrape_success` at `:9308/metrics`. It only reads: no group, no commits. |
| Prometheus `v3.15.1` | Scrapes every 5 s, evaluates `monitoring/alerts.yml`. UI at http://localhost:9090 |
| Alert `ConsumerLagHigh` | `max by (group) (kafka_consumergroup_lag_seconds) > 60` **for 30s** (lab values) |
| Alert `ConsumerLagNearRetention` | Lag above **half of retention** (3.5 days for the 7-day topics) means data loss is coming (M8 exp. 5) |
| Exact meaning of `lag_seconds` | The age of the first **surviving** unread record: the record the group will actually read next. On compacted topics (the CDC topics) or after retention, the committed offset's own record may be gone; `kafka_consumergroup_lag_offset_gap` shows how many offsets were skipped to reach the survivor. (CodeRabbit, PR #10.) |
| Metric + alert `ConsumerLagUnknown` | A partition that is behind but whose oldest record couldn't be read (slow fetch, or deleted by retention) gets `kafka_consumergroup_lag_seconds_unknown=1` and **no** seconds sample. Reporting `0` would look like "caught up" and silence `ConsumerLagHigh`. (Found by CodeRabbit on PR #10.) |
| Alert `LagExporterDown` | **Monitor the monitor**: a dead exporter shows no lag, which looks exactly like "all good" |
| Compose profile `monitoring` | Opt-in: `make up` and CI's main stack are unchanged. `make monitoring-up` / `make monitoring-down`. `make down` and `make clean` include the profile. |

Why a home-made exporter? It's about 100 lines and shows exactly how lag is
computed. In production you'd use a maintained exporter (for example
kafka-exporter, Burrow or KMinion) or your platform's built-in metrics, and
the same two questions apply: *in messages or in time?* and *who alerts when
the exporter dies?*

### Alert states

```
inactive --(expr true)--> pending --(still true after `for:`)--> firing --(expr false)--> resolved/inactive
```

`for:` stops a brief blip (a rebalance, a deploy) from paging anyone.

## 2. Files changed

```
app/src/main/java/lab/shop/monitor/LagMath.java       pure: lag in messages/seconds, Prometheus text format
app/src/main/java/lab/shop/monitor/LagExporter.java   `lag-exporter` command (HTTP /metrics)
app/src/test/java/lab/shop/monitor/LagMathTest.java   incl. epoch-timestamp and number-format boundaries (from PIT)
monitoring/prometheus.yml, monitoring/alerts.yml      scrape config + 4 alert rules (checked with promtool)
docker-compose.yml                                    lag-exporter + prometheus under profile "monitoring"
scripts/e2e-test.sh                                   step 14 (4 assertions); CI teardown includes the profile
Makefile                                              monitoring-up / monitoring-down; down/clean cover the profile
```

## 3. Experiment (real output)

```bash
make app-build
```

```bash
make monitoring-up
```

Let a group catch up, then stop it while new records keep arriving:

```bash
make clickstream-topic
```

Make sure there's something to consume first. A group with nothing to read
commits no offsets, and the exporter only sees groups with committed offsets:

```bash
scripts/app.sh produce-clicks --count 5
```

```bash
scripts/app.sh consume-clicks --group m15-demo --idle-exit-ms 3000
```

```bash
scripts/app.sh produce-clicks --count 20
```

```bash
curl -s localhost:9308/metrics | grep m15-demo
```

```
kafka_consumergroup_lag_messages{group="m15-demo",topic="shop.app.clickstream",partition="0"} 8
kafka_consumergroup_lag_messages{group="m15-demo",topic="shop.app.clickstream",partition="1"} 8
kafka_consumergroup_lag_messages{group="m15-demo",topic="shop.app.clickstream",partition="2"} 4
kafka_consumergroup_lag_seconds{group="m15-demo",topic="shop.app.clickstream",partition="0"} 7.612
...
```

The message count stays at 20, but the **seconds keep growing** for as long
as nobody consumes. Watch http://localhost:9090/alerts:

```
  +0s   ConsumerLagHigh{group=m15-demo}: inactive
  +52s  ConsumerLagHigh{group=m15-demo}: pending      (lag passed 60 s)
  +83s  ConsumerLagHigh{group=m15-demo}: firing       (still true after for: 30s)
        summary: "Consumer group m15-demo is 1m 33s behind"
```

Start the consumer again:

```bash
scripts/app.sh consume-clicks --group m15-demo --idle-exit-ms 3000
```

```
  +10s after catching up: inactive        lag_seconds now: 0
```

Query it yourself. URL-encode PromQL with `-G --data-urlencode`, because
curl treats `{…}` in a URL as its own glob syntax:

```bash
curl -sG localhost:9090/api/v1/query --data-urlencode 'query=max by (group) (kafka_consumergroup_lag_seconds)' | jq '.data.result[] | {group: .metric.group, seconds: .value[1]}'
```

Graph `kafka_consumergroup_lag_seconds{group="projector"}` in the Prometheus
UI while you stop and start the projector (M6), then repeat the M8 slow
consumer (experiment 3) and watch its lag climb even though the process is
"running".

## 4. Inspect

| What | How |
|---|---|
| Raw metrics | `curl -s localhost:9308/metrics` |
| Alerts (pending / firing) | http://localhost:9090/alerts, or `curl -s localhost:9090/api/v1/alerts \| jq` |
| Rules as loaded | `curl -s localhost:9090/api/v1/rules \| jq '.data.groups[].rules[].name'` |
| Exporter health | `lag_exporter_last_scrape_success`, `lag_exporter_scrape_duration_seconds` |
| CI coverage | `make e2e`, step 14 |

## 5. Exercise

1. Stop the projector (M6) and run `make db-update` a few times. Which alert fires first, and after how long? How would you choose the threshold for a real "notifications within 1 minute" SLA?
2. Kill the exporter (`docker stop shop-lag-exporter`). What happens to `ConsumerLagHigh`, and to `LagExporterDown`? Why is "no data" dangerous on a dashboard?
3. Lag in seconds uses the record's **timestamp**. What if a producer sets timestamps in the future or the past (`CreateTime`)? What does `log.message.timestamp.type=LogAppendTime` change?
4. Write a PromQL expression for "this group's lag is **growing**" (hint: `deriv()` over 5 m). Why is that a better early warning than a fixed threshold?
5. A group was deleted but still exists in your dashboards. How does the exporter treat groups with no committed offsets, and what would you do about stale series?

## 6. Troubleshooting

| Symptom | Fix |
|---|---|
| `lag-exporter` exits at once | The jar is missing: run `make app-build` before `make monitoring-up`. |
| A group isn't in the metrics | It has no committed offsets yet (it never committed), or it doesn't match `--groups`. |
| `kafka_consumergroup_lag_seconds_unknown` = 1 | The partition is behind but its oldest record couldn't be read within 6 s, or it was deleted by retention (M8 exp. 5). `ConsumerLagUnknown` fires after 1 min. |
| `curl .../query?query=...{...}` returns nothing | Use `curl -sG ... --data-urlencode 'query=...'` (curl globbing). |
| Prometheus and the exporter keep running after `docker compose down` | Profile services need the profile: `docker compose --profile monitoring down` (`make down` does this). |

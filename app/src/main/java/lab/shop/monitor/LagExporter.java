package lab.shop.monitor;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * `lag-exporter [--port 9308] [--interval-sec 10] [--groups <regex>]`: a tiny Prometheus exporter.
 *
 * Every interval it lists consumer groups (Admin API), reads their committed offsets and the partitions'
 * end offsets, and, for partitions that are behind, the TIMESTAMP of the oldest unread record (a group-less
 * consumer seeks to the committed offset and reads one record). It serves the result at /metrics:
 *
 *   kafka_consumergroup_lag_messages{group,topic,partition}
 *   kafka_consumergroup_lag_seconds{group,topic,partition}     age of the first SURVIVING unprocessed record
 *   kafka_consumergroup_lag_offset_gap{...}                    offsets skipped to reach it (compaction/retention)
 *   kafka_consumergroup_lag_seconds_unknown{...} = 1           behind, but that age couldn't be read (no fake 0)
 *   lag_exporter_scrape_duration_seconds, lag_exporter_last_scrape_success
 *
 * It only READS: no group id of its own, nothing committed.
 */
public final class LagExporter implements Command {

    private static final Logger log = LoggerFactory.getLogger(LagExporter.class);
    private static final List<String> LABELS = List.of("group", "topic", "partition");

    private final AppConfig config;
    private final int port;
    private final int intervalSec;
    private final Pattern groups;
    private final AtomicReference<String> latest = new AtomicReference<>("# no scrape yet\n");

    public LagExporter(AppConfig config, Args args) {
        this.config = config;
        this.port = args.integer("port", 9308);
        this.intervalSec = args.integer("interval-sec", 10);
        this.groups = Pattern.compile(args.str("groups", ".*"));
    }

    @Override
    public int run() throws Exception {
        HttpServer http = HttpServer.create(new InetSocketAddress(port), 0);
        http.createContext("/metrics", ex -> {
            byte[] body = latest.get().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        });
        http.start();
        log.info("lag exporter on :{}/metrics, scraping every {} s, groups matching '{}'", port, intervalSec, groups);

        Properties ap = config.kafkaClientProperties();
        Properties cp = config.kafkaClientProperties();
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        cp.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        // A committed offset below the log start (retention deleted it) must land on the OLDEST surviving record,
        // not jump to the end (the default "latest"). Group-less and read-only: nothing is ever committed.
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Admin admin = Admin.create(ap); KafkaConsumer<byte[], byte[]> peek = new KafkaConsumer<>(cp)) {
            while (true) {
                long t0 = System.nanoTime();
                boolean ok = true;
                StringBuilder out = new StringBuilder();
                try {
                    out.append(scrape(admin, peek));
                } catch (Exception e) {
                    ok = false;
                    log.warn("scrape failed: {}", e.toString());
                }
                double secs = (System.nanoTime() - t0) / 1e9;
                out.append(LagMath.gauge("lag_exporter_scrape_duration_seconds", "Time the last scrape took.",
                        List.of(), List.of(new LagMath.Sample(List.of(), secs))));
                out.append(LagMath.gauge("lag_exporter_last_scrape_success", "1 if the last scrape succeeded.",
                        List.of(), List.of(new LagMath.Sample(List.of(), ok ? 1 : 0))));
                latest.set(out.toString());
                Thread.sleep(intervalSec * 1000L);
            }
        } finally {
            http.stop(0);
        }
    }

    private String scrape(Admin admin, KafkaConsumer<byte[], byte[]> peek) throws Exception {
        List<LagMath.Sample> messages = new ArrayList<>();
        List<LagMath.Sample> seconds = new ArrayList<>();
        List<LagMath.Sample> unknown = new ArrayList<>();
        List<LagMath.Sample> gaps = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (ConsumerGroupListing g : admin.listConsumerGroups().all().get()) {
            if (!groups.matcher(g.groupId()).matches()) {
                continue;
            }
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(g.groupId()).partitionsToOffsetAndMetadata().get();
            committed.values().removeIf(java.util.Objects::isNull);
            if (committed.isEmpty()) {
                continue;
            }
            Map<TopicPartition, Long> end = peek.endOffsets(committed.keySet());
            Map<TopicPartition, Long> gap = new HashMap<>();
            Map<TopicPartition, Long> oldest = oldestUnreadTimestamps(peek, committed, end, gap);
            for (Map.Entry<TopicPartition, OffsetAndMetadata> e : committed.entrySet()) {
                TopicPartition tp = e.getKey();
                long c = e.getValue().offset();
                long endOffset = end.getOrDefault(tp, c);
                List<String> labels = List.of(g.groupId(), tp.topic(), String.valueOf(tp.partition()));
                long lag = LagMath.lagMessages(c, endOffset);
                messages.add(new LagMath.Sample(labels, lag));
                if (lag > 0 && !oldest.containsKey(tp)) {
                    // Behind, but the oldest record's timestamp couldn't be read (slow fetch, or retention deleted
                    // it). "Unknown" must not look like "caught up", so no seconds sample: count it instead.
                    unknown.add(new LagMath.Sample(labels, 1));
                    continue;
                }
                seconds.add(new LagMath.Sample(labels, LagMath.lagSeconds(c, endOffset, oldest.getOrDefault(tp, -1L), now)));
                if (lag > 0) {
                    gaps.add(new LagMath.Sample(labels, gap.getOrDefault(tp, 0L)));
                }
            }
        }
        return LagMath.gauge("kafka_consumergroup_lag_messages", "Records between the committed offset and the end.",
                LABELS, messages)
                + LagMath.gauge("kafka_consumergroup_lag_seconds", "Age of the oldest record the group has not processed.",
                LABELS, seconds)
                + LagMath.gauge("kafka_consumergroup_lag_seconds_unknown",
                "1 = this partition is behind but the age of its oldest record could not be read.", LABELS, unknown)
                + LagMath.gauge("kafka_consumergroup_lag_offset_gap",
                "Offsets between the committed offset and the first SURVIVING record (compaction or retention removed them).",
                LABELS, gaps);
    }

    /** For each lagging partition: the timestamp of the record at the committed offset (the oldest unread). */
    private static Map<TopicPartition, Long> oldestUnreadTimestamps(KafkaConsumer<byte[], byte[]> peek,
            Map<TopicPartition, OffsetAndMetadata> committed, Map<TopicPartition, Long> end, Map<TopicPartition, Long> gap) {
        Map<TopicPartition, Long> out = new HashMap<>();
        for (Map.Entry<TopicPartition, OffsetAndMetadata> e : committed.entrySet()) {
            TopicPartition tp = e.getKey();
            if (end.getOrDefault(tp, 0L) <= e.getValue().offset()) {
                continue;
            }
            peek.assign(List.of(tp));
            peek.seek(tp, e.getValue().offset());
            // poll() may legally return nothing if the fetch doesn't finish in time: retry until a deadline.
            long deadline = System.currentTimeMillis() + 6_000;
            while (!out.containsKey(tp) && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<byte[], byte[]> r : peek.poll(Duration.ofSeconds(1))) {
                    // The first SURVIVING record at/after the committed offset. On compacted topics (our CDC
                    // topics) or after retention, the committed offset's own record may be gone: the age is then
                    // that of the next record the group will actually read, and the gap is exported separately.
                    out.put(tp, r.timestamp());
                    gap.put(tp, LagMath.lagMessages(e.getValue().offset(), r.offset()));
                    break;
                }
            }
        }
        peek.assign(List.of());
        return out;
    }
}

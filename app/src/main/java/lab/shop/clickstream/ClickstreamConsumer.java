package lab.shop.clickstream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads clickstream events with a consumer group and "processes" them by appending a line to a
 * durable file, out/&lt;group&gt;.jsonl. That file is our stand-in for a database: check-clicks reads
 * it afterwards to find duplicates and gaps.
 *
 * Processing is BATCHED, like most real sinks: records are buffered and written every --batch-size
 * records (or when the topic goes quiet). That's exactly where commit strategy matters:
 *
 *   --commit manual (default)  write the batch, fsync, THEN commitSync() those offsets.
 *       A crash before the commit means the batch is re-delivered: DUPLICATES, never loss (at-least-once).
 *   --commit auto              enable.auto.commit=true: poll() commits, every auto.commit.interval.ms,
 *       the offsets of everything poll() has already RETURNED, including records still sitting
 *       unwritten in our buffer. A crash then means those records are never re-delivered: LOSS.
 *
 * --crash-after-received N   halt (like kill -9) right after the Nth record enters the buffer
 * --crash-before-commit N    halt right after a batch is written, once N records are written, before commitSync
 */
public final class ClickstreamConsumer implements Command {

    private static final Logger log = LoggerFactory.getLogger(ClickstreamConsumer.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final AppConfig config;
    private final String topic;
    private final String group;
    private final boolean manual;
    private final int batchSize;
    private final int delayMs;
    private final int maxPoll;
    private final int autoCommitMs;
    private final String from;
    private final int idleExitMs;
    private final int crashAfterReceived;
    private final int crashBeforeCommit;
    private final int maxPollIntervalMs;
    private final String groupProtocol;

    // Buffered ("received but not yet written") records, and the offsets they will let us commit.
    private final List<String> buffer = new ArrayList<>();
    private final Map<TopicPartition, OffsetAndMetadata> pendingOffsets = new HashMap<>();
    private long received;
    private long written;
    private BufferedWriter sink;
    private FileChannel sinkChannel;
    private KafkaConsumer<String, String> consumer;
    private volatile boolean running = true;
    private long lastRecordAt;            // 0 until partitions are assigned
    private long startedAt;

    public ClickstreamConsumer(AppConfig config, Args args) {
        this.config = config;
        this.topic = args.str("topic", "shop.app.clickstream");
        this.group = args.str("group", "clickstream-reader");
        String commit = args.str("commit", "manual");
        if (!commit.equals("manual") && !commit.equals("auto")) {
            throw new IllegalArgumentException("--commit must be manual or auto");
        }
        this.manual = commit.equals("manual");
        this.batchSize = args.integer("batch-size", 10);
        this.delayMs = args.integer("delay-ms", 0);
        this.maxPoll = args.integer("max-poll", 50);
        this.autoCommitMs = args.integer("auto-commit-ms", 1000);
        this.from = args.str("from", "earliest");
        this.idleExitMs = args.integer("idle-exit-ms", 0);
        this.crashAfterReceived = args.integer("crash-after-received", 0);
        this.crashBeforeCommit = args.integer("crash-before-commit", 0);
        this.maxPollIntervalMs = args.integer("max-poll-interval-ms", 60_000);
        this.groupProtocol = args.str("group-protocol", "classic");
        if (!groupProtocol.equals("classic") && !groupProtocol.equals("consumer")) {
            throw new IllegalArgumentException("--group-protocol must be classic or consumer");
        }
    }

    @Override
    public int run() throws Exception {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        // Consumers with the same group.id share the topic's partitions and one set of committed offsets.
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, group + "-" + Instance.name());
        // Deserializers: bytes -> String. We parse the JSON ourselves, so a bad value can't crash the poll loop.
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Where a group with NO committed offset starts: earliest = from the beginning, latest = only new records.
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, from);
        // Max records one poll() returns. Small values make the commit demos easy to follow.
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPoll);
        // If we don't call poll() within this time, the consumer leaves the group and its partitions move.
        p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, maxPollIntervalMs);
        // Rebalance protocol (M8):
        //   classic  = the original protocol: the CLIENTS run the assignment; with the default assignor a
        //              rebalance revokes EVERY partition from EVERY member first ("stop the world").
        //   consumer = KIP-848 (default broker-side in Kafka 4): the BROKER computes the assignment and moves
        //              only the partitions that need to move; the others keep processing.
        p.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, groupProtocol);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, !manual);
        if (!manual) {
            p.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, autoCommitMs);
        }

        Path sinkPath = config.outDir().resolve(group + ".jsonl");
        sinkChannel = FileChannel.open(sinkPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND);
        sink = new BufferedWriter(Channels.newWriter(sinkChannel, StandardCharsets.UTF_8));

        consumer = new KafkaConsumer<>(p);
        startedAt = System.currentTimeMillis();
        CountDownLatch stopped = new CountDownLatch(1);

        // Graceful shutdown: Ctrl-C / docker stop sends SIGINT/SIGTERM. wakeup() is the ONE consumer
        // method that is safe to call from another thread: it makes a blocked poll() throw WakeupException.
        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (stopped.getCount() == 0) {
                return;  // loop already finished normally (e.g. --idle-exit-ms)
            }
            log.info("Shutdown requested: waking the poll loop");
            running = false;
            consumer.wakeup();
            try {
                stopped.await();
            } catch (InterruptedException e) {
                mainThread.interrupt();
            }
        }, "shutdown"));

        log.info("Consuming {} as group={} protocol={} commit={} batch={} maxPoll={}{} from={} -> {}",
                topic, group, groupProtocol, manual ? "MANUAL" : "AUTO", batchSize, maxPoll,
                manual ? "" : " autoCommitMs=" + autoCommitMs, from, sinkPath);

        try {
            consumer.subscribe(List.of(topic), new Rebalance());
            while (running) {
                // poll() does far more than fetch: it joins the group, heartbeats, receives assignments,
                // runs rebalance callbacks and, with auto-commit, commits in the background.
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    // Topic went quiet: write a partial batch so nothing waits forever.
                    flushAndCommit("idle");
                    // The idle clock only runs once we own partitions: joining a group can take a while
                    // (e.g. ~45 s after a crash, until the dead member's session times out).
                    if (idleExitMs > 0 && lastRecordAt > 0
                            && System.currentTimeMillis() - lastRecordAt >= idleExitMs) {
                        log.info("No records for {} ms: exiting (--idle-exit-ms)", idleExitMs);
                        break;
                    }
                    continue;
                }
                lastRecordAt = System.currentTimeMillis();
                log.info("poll returned {} records from partitions {}", records.count(), records.partitions()
                        .stream().map(TopicPartition::partition).sorted().toList());

                for (ConsumerRecord<String, String> rec : records) {
                    process(rec);
                    if (buffer.size() >= batchSize) {
                        flushAndCommit("batch full");
                    }
                }
            }
        } catch (WakeupException e) {
            // Expected during shutdown.
        } finally {
            try {
                flushAndCommit("shutdown");      // finish the work we already have...
            } finally {
                consumer.close();                // ...then leave the group cleanly (immediate rebalance)
                sink.close();
                log.info("Closed. received={} written={}", received, written);
                stopped.countDown();
            }
        }
        return 0;
    }

    /** "Processing": parse defensively, then buffer a line describing what we saw. */
    private void process(ConsumerRecord<String, String> rec) throws Exception {
        if (delayMs > 0) {
            Thread.sleep(delayMs);  // simulate slow work, so auto-commit timers fire mid-batch
        }
        ObjectNode line = JSON.createObjectNode()
                .put("p", rec.partition()).put("o", rec.offset()).put("key", rec.key());
        try {
            JsonNode v = rec.value() == null ? null : JSON.readTree(rec.value());
            if (v != null && v.has("seq")) {
                line.put("seq", v.get("seq").asInt());
            }
        } catch (IOException notJson) {
            // M3 left some hand-typed records in this topic. Don't crash; record it (M9 adds a DLQ).
            line.put("invalid", true);
            log.warn("p{}@{} value is not JSON: {}", rec.partition(), rec.offset(), rec.value());
        }
        buffer.add(line.toString());
        pendingOffsets.put(new TopicPartition(rec.topic(), rec.partition()),
                new OffsetAndMetadata(rec.offset() + 1));   // commit = NEXT offset to read
        received++;
        log.debug("p{}@{} key={} buffered", rec.partition(), rec.offset(), rec.key());

        if (crashAfterReceived > 0 && received >= crashAfterReceived) {
            crash("after receiving record #" + received + " (p" + rec.partition() + "@" + rec.offset()
                    + "); " + buffer.size() + " records buffered but NOT written");
        }
    }

    /** Write the buffer durably, then (manual mode) commit exactly what was written. */
    private void flushAndCommit(String reason) throws IOException {
        if (buffer.isEmpty()) {
            return;
        }
        for (String l : buffer) {
            sink.write(l);
            sink.newLine();
        }
        sink.flush();
        sinkChannel.force(false);           // fsync: the write survives a crash
        int batch = buffer.size();
        written += batch;
        log.info("wrote {} records ({}) total written={}", batch, reason, written);
        buffer.clear();

        if (crashBeforeCommit > 0 && written >= crashBeforeCommit) {
            crash("after WRITING " + written + " records, BEFORE committing their offsets");
        }

        if (manual) {
            // Synchronous: returns only when the broker stored the offsets (retries on retriable errors).
            try {
                consumer.commitSync(pendingOffsets);
                log.info("committed {}", describe(pendingOffsets));
            } catch (CommitFailedException kickedOut) {
                // We took longer than max.poll.interval.ms between polls, so the group removed us and
                // gave our partitions away. The work is written but its offsets aren't committed: the new
                // owner will re-read those records (duplicates, not loss). The next poll() rejoins the group.
                log.error("commit REJECTED: removed from the group (time between polls > max.poll.interval.ms = {} ms). "
                        + "These {} written records will be re-delivered (duplicates). Rejoining on next poll.",
                        maxPollIntervalMs, batch);
            }
        }
        pendingOffsets.clear();
    }

    private void crash(String why) {
        log.error("CRASH {}. Halting without closing or committing (like kill -9).", why);
        System.out.flush();
        Runtime.getRuntime().halt(137);
    }

    private static String describe(Map<TopicPartition, OffsetAndMetadata> offsets) {
        Map<Integer, Long> m = new TreeMap<>();
        offsets.forEach((tp, om) -> m.put(tp.partition(), om.offset()));
        return "next offsets " + m;
    }

    /** Rebalance hooks: the moment partitions are taken away is the last chance to commit for them. */
    private final class Rebalance implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            if (!partitions.isEmpty()) {
                log.info("partitions REVOKED {}: flushing and committing before giving them up",
                        partitions.stream().map(TopicPartition::partition).sorted().toList());
                try {
                    flushAndCommit("rebalance");
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            log.info("partitions ASSIGNED {} ({} ms after start)",
                    partitions.stream().map(TopicPartition::partition).sorted().toList(),
                    System.currentTimeMillis() - startedAt);
            if (!partitions.isEmpty()) {
                lastRecordAt = System.currentTimeMillis();
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            // Lost (not revoked) = we were kicked out; another member may already own them. Don't commit.
            log.warn("partitions LOST {}: dropping {} buffered records (they will be re-delivered elsewhere)",
                    partitions, buffer.size());
            buffer.clear();
            pendingOffsets.clear();
        }
    }
}

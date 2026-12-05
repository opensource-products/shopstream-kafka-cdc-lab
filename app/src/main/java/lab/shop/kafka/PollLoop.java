package lab.shop.kafka;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Pattern;
import lab.shop.config.AppConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The consumer loop every M6+ service shares, so the commit rule lives in ONE place:
 *
 *   poll -> handle each record (its side effects are durable when handle() returns)
 *        -> handler.beforeCommit() (e.g. wait for produced records to be acknowledged)
 *        -> commitSync()
 *
 * If handle() or beforeCommit() throws (DB down, broker unreachable...), NOTHING is committed and the
 * process exits non-zero. On restart the batch is re-delivered: at-least-once. That's why handlers
 * must be idempotent. (M9 replaces "exit" with retry/backoff and a dead-letter topic.)
 */
public final class PollLoop {

    /** What a service does with each record. */
    public interface Handler {
        void handle(ConsumerRecord<String, String> record) throws Exception;

        /** Called after a batch, before offsets are committed. */
        default void beforeCommit() throws Exception {
        }

        /** One-line summary logged after each batch. */
        default String stats() {
            return "";
        }
    }

    private static final Logger log = LoggerFactory.getLogger(PollLoop.class);

    private final AppConfig config;
    private final String group;
    private final List<String> topics;
    private final Pattern pattern;
    private final String from;
    private final int idleExitMs;
    private final boolean commit;

    private PollLoop(AppConfig config, String group, List<String> topics, Pattern pattern,
                     String from, int idleExitMs, boolean commit) {
        this.config = config;
        this.group = group;
        this.topics = topics;
        this.pattern = pattern;
        this.from = from;
        this.idleExitMs = idleExitMs;
        this.commit = commit;
    }

    public static PollLoop topics(AppConfig c, String group, List<String> topics, String from, int idleExitMs) {
        return new PollLoop(c, group, topics, null, from, idleExitMs, true);
    }

    /** Read-only viewer: subscribes by regex, never commits. */
    public static PollLoop viewer(AppConfig c, String group, Pattern pattern, int idleExitMs) {
        return new PollLoop(c, group, null, pattern, "earliest", idleExitMs, false);
    }

    public int run(Handler handler) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, group + "-" + lab.shop.clickstream.Instance.name());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);     // we commit after durable processing
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, from);
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        // How often the consumer re-checks the regex for NEW topics (e.g. batch_runs appears later).
        p.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5_000);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (stopped.getCount() == 0) {
                return;
            }
            log.info("[{}] shutdown requested", group);
            consumer.wakeup();
            try {
                stopped.await();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }, "shutdown"));

        ConsumerRebalanceListener listener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                // Nothing buffered: every batch is fully handled and committed before the next poll.
                if (!parts.isEmpty()) {
                    log.info("[{}] partitions revoked {}", group, parts);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> parts) {
                log.info("[{}] partitions assigned {}", group, parts.stream().map(TopicPartition::toString).sorted().toList());
            }
        };

        int exit = 0;
        long lastActivity = 0;  // idle clock starts once partitions are assigned
        try {
            if (pattern != null) {
                consumer.subscribe(pattern, listener);
            } else {
                consumer.subscribe(topics, listener);
            }
            log.info("[{}] subscribed to {} (from={}, commit={})", group, pattern != null ? pattern : topics, from, commit);
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (lastActivity == 0 && !consumer.assignment().isEmpty()) {
                    lastActivity = System.currentTimeMillis();
                }
                if (records.isEmpty()) {
                    if (idleExitMs > 0 && lastActivity > 0 && System.currentTimeMillis() - lastActivity >= idleExitMs) {
                        log.info("[{}] idle for {} ms: exiting. {}", group, idleExitMs, handler.stats());
                        break;
                    }
                    continue;
                }
                lastActivity = System.currentTimeMillis();
                for (ConsumerRecord<String, String> rec : records) {
                    handler.handle(rec);
                }
                handler.beforeCommit();
                if (commit) {
                    consumer.commitSync();   // = positions after this batch, all handled durably above
                }
                log.info("[{}] batch of {} done{}. {}", group, records.count(), commit ? ", offsets committed" : "", handler.stats());
            }
        } catch (WakeupException e) {
            log.info("[{}] stopping. {}", group, handler.stats());
        } catch (Exception e) {
            log.error("[{}] FAILED, offsets for the current batch NOT committed (will be re-delivered): {}", group, e.toString());
            exit = 1;
        } finally {
            consumer.close();
            stopped.countDown();
        }
        return exit;
    }
}

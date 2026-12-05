package lab.shop.kafka;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Pattern;
import lab.shop.clickstream.Instance;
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
 * The consumer loop every M6+ service shares, so the delivery rules live in ONE place:
 *
 *   poll -> for each record: handle() with failure handling (below)
 *        -> handler.beforeCommit() (e.g. wait for produced records to be acknowledged)
 *        -> commitSync()
 *
 * Failure handling per record (M9), by {@link Failures#classify}:
 *   POISON     -> publish it to shop.dlq (acknowledged), then carry on: its offset gets committed with
 *                 the batch, so one bad record never blocks the partition.
 *   TRANSIENT  -> handler.recover() (e.g. reconnect), sleep with exponential backoff, retry the SAME record.
 *                 Up to --retry-budget-sec; then exit non-zero WITHOUT committing (restart = re-delivery).
 *                 Transient failures are never dead-lettered: the record is fine, the world isn't.
 *   FATAL      -> exit non-zero without committing.
 *
 * The retry budget must stay below max.poll.interval.ms: while we sleep we don't poll, and a consumer that
 * doesn't poll in time is removed from the group (M8 experiment 3).
 */
public final class PollLoop {

    /** What a service does with each record. */
    public interface Handler {
        void handle(ConsumerRecord<String, String> record) throws Exception;

        /** Called after a batch, before offsets are committed. */
        default void beforeCommit() throws Exception {
        }

        /** Called before retrying after a TRANSIENT failure, e.g. to reopen a database connection. */
        default void recover() throws Exception {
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
    private int retryBudgetSec = 60;
    private long deadLettered;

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

    /** Read-only viewer: subscribes by regex, never commits, never dead-letters. */
    public static PollLoop viewer(AppConfig c, String group, Pattern pattern, int idleExitMs) {
        return new PollLoop(c, group, null, pattern, "earliest", idleExitMs, false);
    }

    public PollLoop retryBudgetSec(int seconds) {
        this.retryBudgetSec = seconds;
        return this;
    }

    public int run(Handler handler) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, group + "-" + Instance.name());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);     // we commit after durable processing
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, from);
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        // Retrying a record blocks polling: leave a minute of margin over the retry budget.
        p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (retryBudgetSec + 60) * 1000);
        // How often the consumer re-checks the regex for NEW topics (e.g. batch_runs appears later).
        p.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5_000);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p);
        DeadLetters dlq = commit ? new DeadLetters(config, group) : null;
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
            log.info("[{}] subscribed to {} (from={}, commit={}, retryBudget={}s)",
                    group, pattern != null ? pattern : topics, from, commit, retryBudgetSec);
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (lastActivity == 0 && !consumer.assignment().isEmpty()) {
                    lastActivity = System.currentTimeMillis();
                }
                if (records.isEmpty()) {
                    if (idleExitMs > 0 && lastActivity > 0 && System.currentTimeMillis() - lastActivity >= idleExitMs) {
                        log.info("[{}] idle for {} ms: exiting. {}{}", group, idleExitMs, handler.stats(), dlqStats());
                        break;
                    }
                    continue;
                }
                lastActivity = System.currentTimeMillis();
                for (ConsumerRecord<String, String> rec : records) {
                    handleWithFailurePolicy(rec, handler, dlq);
                }
                handler.beforeCommit();
                if (commit) {
                    consumer.commitSync();   // = positions after this batch, all handled durably above
                }
                log.info("[{}] batch of {} done{}. {}{}", group, records.count(), commit ? ", offsets committed" : "",
                        handler.stats(), dlqStats());
            }
        } catch (WakeupException e) {
            log.info("[{}] stopping. {}{}", group, handler.stats(), dlqStats());
        } catch (Exception e) {
            log.error("[{}] FAILED, offsets for the current batch NOT committed (will be re-delivered): {}", group, e.toString());
            exit = 1;
        } finally {
            consumer.close();
            if (dlq != null) {
                dlq.close();
            }
            stopped.countDown();
        }
        return exit;
    }

    private void handleWithFailurePolicy(ConsumerRecord<String, String> rec, Handler handler, DeadLetters dlq)
            throws Exception {
        String where = rec.topic() + " p" + rec.partition() + "@" + rec.offset();
        long started = System.currentTimeMillis();
        for (int attempt = 1; ; attempt++) {
            try {
                handler.handle(rec);
                if (attempt > 1) {
                    log.info("[{}] {} succeeded on attempt {} after {} ms", group, where, attempt,
                            System.currentTimeMillis() - started);
                }
                return;
            } catch (WakeupException shutdown) {
                throw shutdown;
            } catch (Exception e) {
                switch (Failures.classify(e)) {
                    case POISON -> {
                        if (dlq == null) {
                            log.warn("[{}] {} POISON (viewer, not dead-lettered): {}", group, where, e.getMessage());
                            return;
                        }
                        dlq.send(rec, e);
                        deadLettered++;
                        log.warn("[{}] {} POISON -> dead-lettered to {}: {}", group, where, DeadLetters.TOPIC, e.getMessage());
                        return;
                    }
                    case TRANSIENT -> {
                        long elapsed = System.currentTimeMillis() - started;
                        if (elapsed >= retryBudgetSec * 1000L) {
                            log.error("[{}] {} still failing after {} attempts / {} s (retry budget exhausted)",
                                    group, where, attempt, elapsed / 1000);
                            throw e;
                        }
                        long sleep = Failures.backoffMs(attempt);
                        log.warn("[{}] {} TRANSIENT failure (attempt {}): {}. Retrying in {} ms", group, where,
                                attempt, rootMessage(e), sleep);
                        Thread.sleep(sleep);
                        try {
                            handler.recover();
                        } catch (Exception stillDown) {
                            log.warn("[{}] recover() failed: {}", group, rootMessage(stillDown));
                        }
                    }
                    case FATAL -> throw e;
                    default -> throw e;
                }
            }
        }
    }

    private String dlqStats() {
        return deadLettered > 0 ? " deadLettered=" + deadLettered : "";
    }

    private static String rootMessage(Throwable t) {
        Throwable r = t;
        while (r.getCause() != null) {
            r = r.getCause();
        }
        return r.getClass().getSimpleName() + ": " + r.getMessage();
    }
}

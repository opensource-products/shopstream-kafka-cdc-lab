package lab.shop.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import lab.shop.config.AppConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * `<command> --replay-dlq`: after the cause of a failure is fixed, run this group's dead letters through
 * the SAME handler again.
 *
 * - Reads shop.dlq with its own group "<group>-dlq-replay", so progress is remembered: each dead letter is
 *   replayed once. Records from other groups are skipped.
 * - Bounded: stops at the end offsets observed at start.
 * - Each record is rebuilt with its ORIGINAL topic/partition/offset (from the dlq.* headers) so handlers,
 *   logs and dedupe ids behave exactly as in normal processing.
 * - A record that is STILL poison stops the replay without committing it (order is preserved; fix the
 *   cause and run again). With skipPoison (--skip-poison) the operator declares such records unfixable:
 *   they are skipped (they stay in shop.dlq for audit; only the replay position moves past them).
 * - Handlers must be idempotent and must ignore stale events, because by now newer changes for the same
 *   key may already have been applied.
 *
 * Exit codes: 0 replayed everything for this group   3 a record is still poison   1 other failure
 */
public final class DlqReplayer {

    private static final Logger log = LoggerFactory.getLogger(DlqReplayer.class);

    public static int run(AppConfig config, String group, PollLoop.Handler handler, boolean skipPoison) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group + "-dlq-replay");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        int replayed = 0;
        int skipped = 0;
        int discarded = 0;
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> parts = c.partitionsFor(DeadLetters.TOPIC).stream()
                    .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
            if (parts.isEmpty()) {
                log.error("{} doesn't exist (make dlq-topic)", DeadLetters.TOPIC);
                return 1;
            }
            c.assign(parts);
            Map<TopicPartition, Long> end = c.endOffsets(parts);
            for (TopicPartition tp : parts) {
                OffsetAndMetadata done = c.committed(java.util.Set.of(tp)).get(tp);
                c.seek(tp, done == null ? c.beginningOffsets(List.of(tp)).get(tp) : done.offset());
            }
            log.info("[{}] replaying dead letters from {} (resuming after the last replayed one)", group, DeadLetters.TOPIC);

            while (parts.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, String> dl : c.poll(Duration.ofMillis(500))) {
                    TopicPartition tp = new TopicPartition(dl.topic(), dl.partition());
                    if (dl.offset() >= end.get(tp)) {
                        continue;
                    }
                    if (!group.equals(DeadLetters.header(dl.headers(), DeadLetters.H_GROUP))) {
                        skipped++;
                    } else {
                        ConsumerRecord<String, String> original = rebuild(dl);
                        String where = original.topic() + " p" + original.partition() + "@" + original.offset();
                        try {
                            handler.handle(original);
                            handler.beforeCommit();
                            replayed++;
                            log.info("[{}] replayed dead letter dlq@{} = {} (was: {})", group, dl.offset(), where,
                                    DeadLetters.header(dl.headers(), DeadLetters.H_REASON));
                        } catch (Exception e) {
                            if (Failures.classify(e) == Failures.Kind.POISON && skipPoison) {
                                discarded++;
                                log.warn("[{}] dlq@{} = {} still poison, SKIPPED (--skip-poison; kept in {} for audit): {}",
                                        group, dl.offset(), where, DeadLetters.TOPIC, e.getMessage());
                            } else if (Failures.classify(e) == Failures.Kind.POISON) {
                                log.error("[{}] dlq@{} = {} is STILL poison: {}. Fix the cause and replay again "
                                        + "(or skip unfixable records deliberately with --skip-poison).",
                                        group, dl.offset(), where, e.getMessage());
                                return 3;
                            } else {
                                throw e;
                            }
                        }
                    }
                    c.commitSync(Map.of(tp, new OffsetAndMetadata(dl.offset() + 1)));
                }
            }
        } catch (Exception e) {
            log.error("[{}] DLQ replay failed: {}", group, e.toString());
            return 1;
        }
        log.info("[{}] DLQ replay done: replayed={} skippedPoison={} (other groups' dead letters ignored={})",
                group, replayed, discarded, skipped);
        return 0;
    }

    /** The original record as the consumer first saw it, from the dlq.* headers. */
    static ConsumerRecord<String, String> rebuild(ConsumerRecord<String, String> dl) {
        String topic = DeadLetters.header(dl.headers(), DeadLetters.H_TOPIC);
        int partition = Integer.parseInt(DeadLetters.header(dl.headers(), DeadLetters.H_PARTITION));
        long offset = Long.parseLong(DeadLetters.header(dl.headers(), DeadLetters.H_OFFSET));
        return new ConsumerRecord<>(topic, partition, offset, dl.timestamp(), TimestampType.CREATE_TIME,
                -1, -1, dl.key(), dl.value(), dl.headers(), java.util.Optional.empty());
    }

    private DlqReplayer() {
    }
}

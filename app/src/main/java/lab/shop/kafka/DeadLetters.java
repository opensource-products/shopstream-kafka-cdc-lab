package lab.shop.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Properties;
import lab.shop.config.AppConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes poison records to shop.dlq, UNCHANGED (same key, same value, original headers kept),
 * plus dlq.* headers that say where it came from and why it failed. Keeping the original bytes means
 * it can be replayed exactly once the cause is fixed (`--replay-dlq`).
 *
 * One DLQ topic for all services; dlq.group says which consumer group gave up on it.
 */
public final class DeadLetters implements AutoCloseable {

    public static final String TOPIC = "shop.dlq";
    public static final String H_GROUP = "dlq.group";
    public static final String H_TOPIC = "dlq.topic";
    public static final String H_PARTITION = "dlq.partition";
    public static final String H_OFFSET = "dlq.offset";
    public static final String H_REASON = "dlq.reason";
    public static final String H_ERROR = "dlq.error";
    public static final String H_FAILED_AT = "dlq.failed-at";

    private final KafkaProducer<String, String> producer;
    private final String group;

    public DeadLetters(AppConfig config, String group) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, group + "-dlq");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // A missing DLQ topic must fail fast, not block for a minute.
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        this.producer = new KafkaProducer<>(p);
        this.group = group;
    }

    /** Blocks until the broker has the dead letter: only then may the source offset be committed. */
    public void send(ConsumerRecord<String, String> rec, Throwable error) throws Exception {
        ProducerRecord<String, String> dl = new ProducerRecord<>(TOPIC, rec.key(), rec.value());
        for (Header h : rec.headers()) {
            dl.headers().add(h);
        }
        Headers hs = dl.headers();
        put(hs, H_GROUP, group);
        put(hs, H_TOPIC, rec.topic());
        put(hs, H_PARTITION, String.valueOf(rec.partition()));
        put(hs, H_OFFSET, String.valueOf(rec.offset()));
        put(hs, H_REASON, error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage());
        put(hs, H_ERROR, error.getClass().getName());
        put(hs, H_FAILED_AT, Instant.now().toString());
        producer.send(dl).get();
    }

    static void put(Headers hs, String key, String value) {
        hs.remove(key);
        hs.add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    /** Header value as text, or null. */
    public static String header(Headers hs, String key) {
        Header h = hs.lastHeader(key);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        producer.close();
    }
}

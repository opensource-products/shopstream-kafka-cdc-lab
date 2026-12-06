package lab.shop.clickstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Produces clickstream events: an ordinary application event stream, separate from CDC.
 *
 * Key = "customer-<id>", so all of one customer's events go to one partition, in order.
 * Value = ClickEvent as JSON. Headers carry metadata that isn't part of the business payload.
 */
public final class ClickstreamProducer implements Command {

    private static final Logger log = LoggerFactory.getLogger(ClickstreamProducer.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> TYPES = List.of("PAGE_VIEW", "PAGE_VIEW", "SEARCH", "ADD_TO_CART");
    private static final List<String> SKUS = List.of("KB-101", "MS-202", "MN-303", "HD-404", "HS-505");

    private final AppConfig config;
    private final String topic;
    private final int count;
    private final int customers;
    private final boolean keyed;
    private final int delayMs;
    private final String acks;

    public ClickstreamProducer(AppConfig config, Args args) {
        this.config = config;
        this.topic = args.str("topic", "shop.app.clickstream");
        this.count = args.integer("count", 20);
        this.customers = args.integer("customers", 5);
        this.keyed = !args.flag("no-key");
        this.delayMs = args.integer("delay-ms", 0);
        // M13: "all" (default) = wait for min.insync.replicas copies; "1" = leader only; "0" = fire and forget.
        this.acks = args.str("acks", "all");
        if (!acks.equals("all") && !acks.equals("1") && !acks.equals("0")) {
            throw new IllegalArgumentException("--acks must be all, 1 or 0");
        }
    }

    @Override
    public int run() throws Exception {
        Properties p = new Properties();
        p.putAll(config.kafkaClientProperties());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "clickstream-producer");
        // Serializers turn our Java objects into the bytes Kafka stores. Kafka never parses them.
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // acks=all: the leader confirms only once every IN-SYNC replica has the record, and refuses the write if
        // fewer than min.insync.replicas are in sync. Main lab: ISR = 1 broker. M13 cluster: 3 replicas, min 2.
        p.put(ProducerConfig.ACKS_CONFIG, acks);
        // Idempotence: the broker de-duplicates the producer's own retries (producer id + sequence),
        // so a network retry can't write the same record twice or reorder a partition.
        // (Default since Kafka 3.0; set explicitly so you see it.)
        // Idempotence requires acks=all; with --acks 1/0 it must be off (the client would reject the combination).
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, acks.equals("all"));
        // Wait up to 10 ms to fill a batch: fewer, larger requests. A latency/throughput trade-off.
        p.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        // Upper bound on send + retries before the callback reports failure. Kafka requires
        // delivery.timeout.ms >= linger.ms + request.timeout.ms (default 30 s), else the constructor throws.
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 45_000);

        Map<Integer, Integer> seqByCustomer = new HashMap<>();
        Map<Integer, AtomicInteger> perPartition = new ConcurrentHashMap<>();
        AtomicInteger failures = new AtomicInteger();
        Random rnd = new Random();

        log.info("Producing {} events to {} ({}), acks={}, bootstrap={}",
                count, topic, keyed ? "keyed by customer" : "NO KEY", acks, config.bootstrapServers());

        // try-with-resources: close() flushes pending batches and releases connections.
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < count; i++) {
                int customerId = 1 + rnd.nextInt(customers);
                int seq = seqByCustomer.merge(customerId, 1, Integer::sum);
                String type = TYPES.get(rnd.nextInt(TYPES.size()));
                String sku = SKUS.get(rnd.nextInt(SKUS.size()));
                ClickEvent event = new ClickEvent(
                        UUID.randomUUID().toString(), customerId, type,
                        type.equals("PAGE_VIEW") ? "/products/" + sku : null,
                        type.equals("ADD_TO_CART") ? sku : null,
                        seq, Instant.now().toString());

                String key = keyed ? "customer-" + customerId : null;
                ProducerRecord<String, String> rec =
                        new ProducerRecord<>(topic, key, JSON.writeValueAsString(event));
                rec.headers()
                        .add("event-id", event.eventId().getBytes(StandardCharsets.UTF_8))
                        .add("source", "java-producer".getBytes(StandardCharsets.UTF_8))
                        .add("schema", "clickevent-v1".getBytes(StandardCharsets.UTF_8));

                // send() is asynchronous: it only queues the record in a batch. The callback runs later,
                // on the producer's I/O thread, once the broker acknowledged (or the send finally failed).
                producer.send(rec, (md, ex) -> {
                    if (ex != null) {
                        failures.incrementAndGet();
                        log.error("FAILED key={} seq={}: {}", key, seq, ex.toString());
                    } else {
                        perPartition.computeIfAbsent(md.partition(), k -> new AtomicInteger()).incrementAndGet();
                        log.info("sent key={} seq={} type={} -> partition={} offset={}",
                                key, seq, type, md.partition(), md.offset());
                    }
                });
                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }
            // Block until every queued record has been acknowledged or failed.
            producer.flush();
        }

        log.info("Done. records per partition: {}  failures: {}", new TreeMap<>(perPartition), failures.get());
        return failures.get() == 0 ? 0 : 1;
    }
}

package lab.shop.outbox;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * `events-print` : every event on shop.events.order with its headers (bounded read, no group).
 * `outbox-check` : do the database and the event stream AGREE? For every service-created order (id >= 2001):
 *                  is there an ORDER_PLACED event, and is every ORDER_PLACED event backed by an order?
 *                  Exit 0 = consistent, 1 = inconsistent (orders nobody heard about, or ghost events).
 */
public final class OutboxCheck implements Command {

    private static final ObjectMapper JSON = new ObjectMapper();
    private final AppConfig config;
    private final boolean printOnly;

    public OutboxCheck(AppConfig config, Args args, boolean printOnly) {
        this.config = config;
        this.printOnly = printOnly;
    }

    @Override
    public int run() throws Exception {
        Set<Long> placedEvents = new TreeSet<>();
        for (ConsumerRecord<String, String> r : readAll()) {
            String type = header(r, "eventType");
            if (printOnly) {
                System.out.printf("p%d@%-3d key=%-5s eventType=%-14s id=%s%n      %s%n", r.partition(), r.offset(), r.key(),
                        type, header(r, "id"), r.value());
            }
            if ("ORDER_PLACED".equals(type) && r.value() != null) {
                JsonNode v = JSON.readTree(r.value());
                placedEvents.add(v.path("orderId").asLong());
            }
        }
        if (printOnly) {
            return 0;
        }

        Set<Long> orders = new TreeSet<>();
        config.requireShop();
        try (Connection db = DriverManager.getConnection(config.shopJdbcUrl(), config.sinkUser(), config.sinkPassword());
             PreparedStatement ps = db.prepareStatement("SELECT id FROM orders WHERE id >= 2001");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                orders.add(rs.getLong(1));
            }
        }
        Set<Long> silent = new TreeSet<>(orders);
        silent.removeAll(placedEvents);
        Set<Long> ghosts = new TreeSet<>(placedEvents);
        ghosts.removeAll(orders);

        System.out.printf("orders in MySQL (id >= 2001): %s%n", orders);
        System.out.printf("ORDER_PLACED events in Kafka: %s%n", placedEvents);
        System.out.printf("orders with NO event (nobody downstream knows): %s%n", silent);
        System.out.printf("events with NO order (ghosts):                  %s%n", ghosts);
        boolean ok = silent.isEmpty() && ghosts.isEmpty();
        System.out.println(ok ? "RESULT: consistent" : "RESULT: INCONSISTENT");
        return ok ? 0 : 1;
    }

    private List<ConsumerRecord<String, String>> readAll() {
        Properties p = config.kafkaClientProperties();
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, String>> out = new java.util.ArrayList<>();
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> parts = c.partitionsFor(OrderEvents.TOPIC).stream()
                    .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
            if (parts.isEmpty()) {
                return out;
            }
            c.assign(parts);
            c.seekToBeginning(parts);
            Map<TopicPartition, Long> end = c.endOffsets(parts);
            while (parts.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                    out.add(r);
                }
            }
        }
        out.sort(java.util.Comparator.comparingInt((ConsumerRecord<String, String> r) -> r.partition())
                .thenComparingLong(ConsumerRecord::offset));
        return out;
    }

    static String header(ConsumerRecord<String, String> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}

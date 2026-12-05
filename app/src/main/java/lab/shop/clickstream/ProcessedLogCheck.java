package lab.shop.clickstream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Collectors;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Evidence, not guesswork: compares out/&lt;group&gt;.jsonl (what the consumer wrote) with the topic's
 * offsets and the group's committed offsets, per partition:
 *
 *   DUPLICATES  offsets written more than once  -> at-least-once redelivery
 *   MISSING     offsets in the topic never written, below the committed offset -> data LOSS
 *   PENDING     offsets at/after the committed offset not yet written -> will be read on restart (fine)
 */
public final class ProcessedLogCheck implements Command {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final AppConfig config;
    private final String topic;
    private final String group;

    public ProcessedLogCheck(AppConfig config, Args args) {
        this.config = config;
        this.topic = args.str("topic", "shop.app.clickstream");
        this.group = args.str("group", "clickstream-reader");
    }

    @Override
    public int run() throws Exception {
        Path file = config.outDir().resolve(group + ".jsonl");
        Map<Integer, Map<Long, Integer>> seen = new TreeMap<>();
        if (Files.exists(file)) {
            for (String line : Files.readAllLines(file)) {
                if (line.isBlank()) {
                    continue;
                }
                JsonNode n = JSON.readTree(line);
                seen.computeIfAbsent(n.get("p").asInt(), k -> new TreeMap<>())
                        .merge(n.get("o").asLong(), 1, Integer::sum);
            }
        }

        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        Properties ap = new Properties();
        ap.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());

        int problems = 0;
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(cp); Admin admin = Admin.create(ap)) {
            List<TopicPartition> tps = c.partitionsFor(topic).stream()
                    .map(pi -> new TopicPartition(topic, pi.partition()))
                    .sorted((a, b) -> Integer.compare(a.partition(), b.partition()))
                    .toList();
            Map<TopicPartition, Long> begin = c.beginningOffsets(tps);
            Map<TopicPartition, Long> end = c.endOffsets(tps);
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();

            System.out.printf("group=%s  file=%s%n", group, file);
            System.out.printf("%-4s %-11s %-10s %-8s %-11s %-8s %s%n",
                    "part", "topic[b,e)", "committed", "written", "duplicates", "missing", "pending");
            for (TopicPartition tp : tps) {
                Map<Long, Integer> s = seen.getOrDefault(tp.partition(), Map.of());
                long b = begin.get(tp);
                long e = end.get(tp);
                OffsetAndMetadata om = committed.get(tp);
                long com = om == null ? b : om.offset();
                long dups = s.values().stream().mapToLong(v -> v - 1).sum();
                List<Long> missing = new java.util.ArrayList<>();
                long pending = 0;
                for (long o = b; o < e; o++) {
                    if (!s.containsKey(o)) {
                        if (o < com) {
                            missing.add(o);
                        } else {
                            pending++;
                        }
                    }
                }
                problems += missing.size();
                System.out.printf("%-4d %-11s %-10s %-8d %-11d %-8s %d%n",
                        tp.partition(), "[" + b + "," + e + ")", om == null ? "-" : String.valueOf(com),
                        s.size(), dups, missing.isEmpty() ? "0" : missing.size() + " " + compact(missing), pending);
            }
        }
        System.out.println(problems == 0
                ? "RESULT: no data loss (duplicates, if any, are at-least-once redelivery)"
                : "RESULT: DATA LOSS: " + problems + " committed offsets were never written");
        return problems == 0 ? 0 : 1;
    }

    private static String compact(List<Long> offsets) {
        return offsets.size() <= 8 ? offsets.toString()
                : offsets.subList(0, 8).stream().map(String::valueOf).collect(Collectors.joining(",", "[", ",...]"));
    }
}

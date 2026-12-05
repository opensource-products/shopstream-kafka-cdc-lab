package lab.shop.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** `dlq-list [--group g]`: every dead letter, where it came from and why. Read-only (no group id). */
public final class DlqList implements Command {

    private final AppConfig config;
    private final String group;

    public DlqList(AppConfig config, Args args) {
        this.config = config;
        this.group = args.str("group", null);
    }

    @Override
    public int run() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        int n = 0;
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> parts = c.partitionsFor(DeadLetters.TOPIC).stream()
                    .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
            c.assign(parts);
            c.seekToBeginning(parts);
            Map<TopicPartition, Long> end = c.endOffsets(parts);
            System.out.printf("%-10s %-14s %-36s %s%n", "dlq", "group", "source", "reason");
            while (parts.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                    String g = DeadLetters.header(r.headers(), DeadLetters.H_GROUP);
                    if (group != null && !group.equals(g)) {
                        continue;
                    }
                    n++;
                    System.out.printf("%-10s %-14s %-36s %s%n", "p" + r.partition() + "@" + r.offset(), g,
                            DeadLetters.header(r.headers(), DeadLetters.H_TOPIC) + " p"
                                    + DeadLetters.header(r.headers(), DeadLetters.H_PARTITION) + "@"
                                    + DeadLetters.header(r.headers(), DeadLetters.H_OFFSET),
                            DeadLetters.header(r.headers(), DeadLetters.H_REASON));
                }
            }
        }
        System.out.println(n + " dead letter(s)" + (group == null ? "" : " for group " + group));
        return 0;
    }
}

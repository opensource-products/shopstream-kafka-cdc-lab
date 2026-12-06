package lab.shop.avro;

import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * `avro-print [--topic shop.avro.shop.orders] [--compare shop.cdc.shop.orders]`: decode Avro CDC records with
 * the schema registry and print them as typed values. Read-only bounded read (no group id).
 *
 * The record bytes hold only a magic byte + the schema id + compact binary data; the deserializer fetches the
 * WRITER's schema from the registry by that id (and caches it). That is why the registry must keep every
 * version forever: old records are decoded with the schema they were written with.
 */
public final class AvroPrinter implements Command {

    private final AppConfig config;
    private final String topic;
    private final String compare;
    private final String registryUrl;
    private final int readerVersion;

    public AvroPrinter(AppConfig config, Args args) {
        this.config = config;
        this.topic = args.str("topic", "shop.avro.shop.orders");
        this.compare = args.str("compare", null);
        this.registryUrl = args.str("registry", "http://registry:8080/apis/registry/v3");
        // Decode rows the way an OLD consumer would: with an older version of the row schema (M12).
        this.readerVersion = args.integer("reader-version", 0);
    }

    @Override
    public int run() {
        Properties p = config.kafkaClientProperties();
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, AvroKafkaDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, AvroKafkaDeserializer.class.getName());
        p.put("apicurio.registry.url", registryUrl);

        Schema reader = readerVersion > 0 ? fetchRowSchema(readerVersion) : null;
        if (reader != null) {
            System.out.println("Decoding rows with READER schema v" + readerVersion + " (as a consumer built against it would)");
        }
        long records = 0;
        long bytes = 0;
        try (KafkaConsumer<Object, Object> c = new KafkaConsumer<>(p)) {
            for (ConsumerRecord<Object, Object> r : boundedRead(c, topic)) {
                records++;
                bytes += Math.max(r.serializedValueSize(), 0);
                System.out.println(reader == null ? describe(r) : describeAs(r, reader));
            }
        }
        System.out.printf("%d records, average value size %d bytes%n", records, records == 0 ? 0 : bytes / records);

        if (compare != null) {
            Properties raw = config.kafkaClientProperties();
            raw.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            raw.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            long n = 0;
            long b = 0;
            try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(raw)) {
                for (ConsumerRecord<byte[], byte[]> r : boundedRead(c, compare)) {
                    if (r.value() != null) {
                        n++;
                        b += r.value().length;
                    }
                }
            }
            System.out.printf("compare: %s has %d records, average value size %d bytes (JSON with embedded schema)%n",
                    compare, n, n == 0 ? 0 : b / n);
        }
        return 0;
    }

    /** One line per record: partition@offset, key, op, before -> after, and the writer schema's fields. */
    static String describe(ConsumerRecord<Object, Object> r) {
        String where = "p" + r.partition() + "@" + r.offset();
        if (r.value() == null) {
            return where + "  key=" + r.key() + "  TOMBSTONE";
        }
        if (!(r.value() instanceof GenericRecord env)) {
            return where + "  key=" + r.key() + "  (not an Avro record: " + r.value().getClass().getSimpleName() + ")";
        }
        Object before = env.get("before");
        Object after = env.get("after");
        Schema rowSchema = rowSchema(env.getSchema());
        return where + "  key=" + r.key() + "  op=" + env.get("op")
                + "  before=" + before + "  after=" + after
                + "  row-schema-fields=" + (rowSchema == null ? "?" : rowSchema.getFields().stream().map(Schema.Field::name).toList());
    }

    /**
     * Avro schema resolution, exactly as a consumer compiled against an older schema experiences it:
     * fields the reader doesn't know are dropped, fields the writer didn't send get the reader's DEFAULT.
     */
    static String describeAs(ConsumerRecord<Object, Object> r, Schema reader) {
        if (!(r.value() instanceof GenericRecord env) || !(env.get("after") instanceof GenericRecord row)) {
            return describe(r);
        }
        try {
            java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
            org.apache.avro.io.BinaryEncoder enc = org.apache.avro.io.EncoderFactory.get().binaryEncoder(out, null);
            new org.apache.avro.generic.GenericDatumWriter<GenericRecord>(row.getSchema()).write(row, enc);
            enc.flush();
            GenericRecord asOld = new org.apache.avro.generic.GenericDatumReader<GenericRecord>(row.getSchema(), reader)
                    .read(null, org.apache.avro.io.DecoderFactory.get().binaryDecoder(out.toByteArray(), null));
            return "p" + r.partition() + "@" + r.offset() + "  key=" + r.key() + "  op=" + env.get("op") + "  after(as reader)=" + asOld;
        } catch (java.io.IOException | org.apache.avro.AvroRuntimeException e) {
            return "p" + r.partition() + "@" + r.offset() + "  CANNOT be read with the reader schema: " + e.getMessage();
        }
    }

    /** The row ("Value") schema of the record's topic, at a given registry version. */
    private Schema fetchRowSchema(int version) {
        String artifact = topic + ".Value";
        String url = registryUrl + "/groups/default/artifacts/" + artifact + "/versions/" + version + "/content";
        try (java.io.InputStream in = java.net.URI.create(url).toURL().openStream()) {
            return new Schema.Parser().parse(in);
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("can't fetch " + artifact + " v" + version + " from the registry: " + e.getMessage(), e);
        }
    }

    /** The "after" field is a union [null, Value]; return the Value record schema. */
    static Schema rowSchema(Schema envelope) {
        Schema.Field after = envelope.getField("after");
        if (after == null) {
            return null;
        }
        Schema s = after.schema();
        if (s.getType() == Schema.Type.UNION) {
            return s.getTypes().stream().filter(t -> t.getType() == Schema.Type.RECORD).findFirst().orElse(null);
        }
        return s.getType() == Schema.Type.RECORD ? s : null;
    }

    private static <K, V> List<ConsumerRecord<K, V>> boundedRead(KafkaConsumer<K, V> c, String t) {
        List<TopicPartition> parts = c.partitionsFor(t).stream()
                .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
        c.assign(parts);
        c.seekToBeginning(parts);
        Map<TopicPartition, Long> end = c.endOffsets(parts);
        List<ConsumerRecord<K, V>> out = new java.util.ArrayList<>();
        while (parts.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
            for (ConsumerRecord<K, V> r : c.poll(Duration.ofMillis(500))) {
                out.add(r);
            }
        }
        out.sort(java.util.Comparator.comparingInt((ConsumerRecord<K, V> r) -> r.partition())
                .thenComparingLong(ConsumerRecord::offset));
        return out;
    }
}

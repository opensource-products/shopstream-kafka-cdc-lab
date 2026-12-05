package lab.shop.batch;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.sink.Sink;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * report --batch-id X : the ONE-SHOT downstream job. Runs, writes its result, exits.
 *
 * It refuses to run unless shop.app.batch-completed holds a BatchCompleted event for X. To find it, it
 * does a BOUNDED read: assign all partitions, note their end offsets NOW, read from the beginning up to
 * those offsets, stop. (A normal subscribe() loop never "ends"; a bounded read does.)
 *
 * Idempotent: the result is upserted into sink.report_runs keyed by batch_id, so re-running the report
 * for the same batch produces the same row, not a second one.
 *
 * Exit codes: 0 report written   3 batch not marked complete   5 data no longer matches the handoff
 */
public final class SalesReport implements Command {

    private static final Logger log = LoggerFactory.getLogger(SalesReport.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final AppConfig config;
    private final String batchId;

    public SalesReport(AppConfig config, Args args) {
        this.config = config;
        this.batchId = args.str("batch-id", null);
        if (batchId == null) {
            throw new IllegalArgumentException("--batch-id is required");
        }
    }

    @Override
    public int run() throws Exception {
        BatchCompleted handoff = findHandoff();
        if (handoff == null) {
            log.error("No BatchCompleted event for '{}' on {}. Refusing to run on possibly incomplete data. "
                    + "Run: scripts/app.sh wait-batch --batch-id {}", batchId, BatchCompleted.TOPIC, batchId);
            return 3;
        }
        log.info("Handoff found: batch '{}' verified at {} with {} invoices", batchId, handoff.verifiedAt(), handoff.processedCount());

        try (Sink sink = Sink.open(config)) {
            Connection db = sink.connection();
            int count;
            BigDecimal total;
            try (PreparedStatement ps = db.prepareStatement(
                    "SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM invoice_ledger WHERE batch_id = ?")) {
                ps.setString(1, batchId);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    count = rs.getInt(1);
                    total = rs.getBigDecimal(2);
                }
            }
            if (count != handoff.processedCount()) {
                log.error("Ledger now has {} invoices for '{}' but the handoff said {}. Data changed after "
                        + "completion; investigate before reporting.", count, batchId, handoff.processedCount());
                return 5;
            }
            try (PreparedStatement ps = db.prepareStatement("""
                    INSERT INTO report_runs (batch_id, invoice_count, invoice_total) VALUES (?, ?, ?) AS n
                    ON DUPLICATE KEY UPDATE invoice_count = n.invoice_count, invoice_total = n.invoice_total,
                                            generated_at = CURRENT_TIMESTAMP(3)""")) {
                ps.setString(1, batchId);
                ps.setInt(2, count);
                ps.setBigDecimal(3, total);
                boolean rerun = ps.executeUpdate() == 2;   // MySQL: 1 = inserted, 2 = updated existing row
                log.info("REPORT batch '{}': {} invoices, total {} -> sink.report_runs{}", batchId, count, total,
                        rerun ? " (re-run: same row updated, not duplicated)" : "");
            }
        }
        return 0;
    }

    /** Bounded read of the handoff topic: up to the end offsets observed at start, then stop. */
    private BatchCompleted findHandoff() throws Exception {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // No group.id: assign() + no commits. Nothing is left behind in __consumer_offsets.
        BatchCompleted found = null;
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> parts = c.partitionsFor(BatchCompleted.TOPIC).stream()
                    .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
            c.assign(parts);
            c.seekToBeginning(parts);
            Map<TopicPartition, Long> end = c.endOffsets(parts);
            while (parts.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, String> rec : c.poll(Duration.ofMillis(500))) {
                    if (batchId.equals(rec.key()) && rec.value() != null) {
                        found = JSON.readValue(rec.value(), BatchCompleted.class);
                    }
                }
            }
        }
        return found;
    }
}

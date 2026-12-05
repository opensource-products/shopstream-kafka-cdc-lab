package lab.shop.batch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import lab.shop.Command;
import lab.shop.cdc.DebeziumEnvelopeParser;
import lab.shop.cdc.ParseResult;
import lab.shop.cdc.Rows;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.sink.Sink;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * wait-batch --batch-id X : blocks until batch X is DONE end to end, then publishes the handoff event.
 *
 * Kafka cannot tell you "the job is finished": a topic has no end, and a quiet topic may just be a slow
 * producer. So completion must be SIGNALLED and VERIFIED:
 *
 *   Phase 1  source signal   read shop.cdc.shop.batch_runs until batch X shows COMPLETED (or FAILED).
 *                            The job wrote that row in the SAME transaction as its invoices, so the
 *                            signal can't exist without the data, and carries expected_count.
 *   Phase 2  processing      poll sink.invoice_ledger until it holds expected_count rows for batch X.
 *                            Counting (not "lag = 0") is what makes this correct: Kafka doesn't order
 *                            events ACROSS topics, so the batch_runs event may arrive before invoices.
 *   Phase 3  handoff         publish BatchCompleted to shop.app.batch-completed (acks=all, flushed).
 *
 * Exit codes (for scripts / orchestrators):  0 done   3 batch FAILED at source   4 timed out
 */
public final class BatchWaiter implements Command {

    private static final Logger log = LoggerFactory.getLogger(BatchWaiter.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String BATCH_TOPIC = "shop.cdc.shop.batch_runs";

    private final AppConfig config;
    private final String batchId;
    private final int timeoutSec;

    public BatchWaiter(AppConfig config, Args args) {
        this.config = config;
        this.batchId = args.str("batch-id", null);
        if (batchId == null) {
            throw new IllegalArgumentException("--batch-id is required");
        }
        this.timeoutSec = args.integer("timeout-sec", 120);
    }

    @Override
    public int run() throws Exception {
        Instant deadline = Instant.now().plusSeconds(timeoutSec);
        log.info("Waiting for batch '{}' (timeout {} s)", batchId, timeoutSec);

        // ---- Phase 1: the source job's own completion signal, via CDC --------------------------------
        JsonNode batchRow = waitForSourceSignal(deadline);
        if (batchRow == null) {
            log.error("TIMEOUT: no COMPLETED/FAILED row for batch '{}' in batch_runs CDC. Did the job run? "
                    + "Is the Debezium connector RUNNING?", batchId);
            return 4;
        }
        String status = Rows.requireText(batchRow, "status");
        if (status.equals("FAILED")) {
            log.error("Batch '{}' FAILED at the source: nothing to hand off. Fix and re-run the job with a NEW batch id.", batchId);
            return 3;
        }
        int expected = (int) Rows.requireLong(batchRow, "expected_count");
        String completedAt = Rows.optText(batchRow, "completed_at");
        log.info("Phase 1 OK: source says batch '{}' COMPLETED at {} with expected_count={}", batchId, completedAt, expected);

        // ---- Phase 2: has OUR pipeline processed everything the job produced? -----------------------
        int processed = waitForProcessing(expected, deadline);
        if (processed < expected) {
            log.error("TIMEOUT: ledger has {}/{} invoices for batch '{}'. Is the projector running? "
                    + "(scripts/app.sh project)", processed, expected, batchId);
            return 4;
        }
        log.info("Phase 2 OK: invoice_ledger has {}/{} invoices for batch '{}'", processed, expected, batchId);

        // ---- Phase 3: hand off ----------------------------------------------------------------------
        BatchCompleted done = new BatchCompleted(batchId, Rows.requireText(batchRow, "job_name"),
                expected, processed, completedAt, Instant.now().toString());
        publish(done);
        log.info("Phase 3 OK: published BatchCompleted to {} -> downstream may start: scripts/app.sh report --batch-id {}",
                BatchCompleted.TOPIC, batchId);
        return 0;
    }

    /** Scan batch_runs CDC from the beginning; keep the latest row for our batch until it's terminal. */
    private JsonNode waitForSourceSignal(Instant deadline) throws InterruptedException {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        // No group.id: a read-only scan with assign(). It commits nothing and leaves no group behind.
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        DebeziumEnvelopeParser parser = new DebeziumEnvelopeParser();
        JsonNode latest = null;
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            // shop.cdc.shop.batch_runs only exists after the FIRST batch ever ran: wait for it to appear.
            List<TopicPartition> parts = List.of();
            while (parts.isEmpty() && Instant.now().isBefore(deadline)) {
                parts = c.partitionsFor(BATCH_TOPIC).stream()
                        .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
                if (parts.isEmpty()) {
                    log.info("  {} doesn't exist yet (no batch has run); waiting", BATCH_TOPIC);
                    Thread.sleep(2000);
                }
            }
            c.assign(parts);
            c.seekToBeginning(parts);
            while (Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> rec : c.poll(Duration.ofMillis(500))) {
                    if (parser.parse(rec.key(), rec.value()) instanceof ParseResult.Change ch
                            && ch.event().after() != null
                            && batchId.equals(Rows.optText(ch.event().after(), "batch_id"))) {
                        latest = ch.event().after();
                        log.info("  batch_runs p{}@{}: batch '{}' status={}", rec.partition(), rec.offset(),
                                batchId, Rows.optText(latest, "status"));
                    }
                }
                String s = latest == null ? null : Rows.optText(latest, "status");
                if ("COMPLETED".equals(s) || "FAILED".equals(s)) {
                    return latest;
                }
            }
        }
        return null;
    }

    private int waitForProcessing(int expected, Instant deadline) throws SQLException, InterruptedException {
        try (Sink sink = Sink.open(config)) {
            Connection db = sink.connection();
            int last = -1;
            while (true) {
                int n;
                try (PreparedStatement ps = db.prepareStatement("SELECT COUNT(*) FROM invoice_ledger WHERE batch_id = ?")) {
                    ps.setString(1, batchId);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        n = rs.getInt(1);
                    }
                }
                if (n != last) {
                    log.info("  invoice_ledger: {}/{} invoices of batch '{}' processed", n, expected, batchId);
                    last = n;
                }
                if (n >= expected || !Instant.now().isBefore(deadline)) {
                    return n;
                }
                Thread.sleep(1000);
            }
        }
    }

    private void publish(BatchCompleted done) throws Exception {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            // .get() = block until the broker acknowledged: we must not report success before that.
            producer.send(new ProducerRecord<>(BatchCompleted.TOPIC, done.batchId(), JSON.writeValueAsString(done))).get();
        }
    }
}

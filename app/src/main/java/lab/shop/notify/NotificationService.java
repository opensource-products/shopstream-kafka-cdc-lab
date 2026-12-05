package lab.shop.notify;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import lab.shop.Command;
import lab.shop.cdc.ChangeEvent;
import lab.shop.cdc.DebeziumEnvelopeParser;
import lab.shop.cdc.Op;
import lab.shop.cdc.ParseResult;
import lab.shop.cdc.Rows;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.kafka.DlqReplayer;
import lab.shop.kafka.PoisonRecordException;
import lab.shop.kafka.PollLoop;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Consumes orders CDC and publishes DOMAIN events to shop.app.notifications.
 * This is the CDC -> business-event translation, and the rules are business decisions:
 *
 *   op=c                          -> ORDER_PLACED
 *   op=u AND status changed        -> ORDER_<new status>       (other column changes: nothing)
 *   op=r (snapshot)               -> nothing: a row that merely EXISTED is not news; re-snapshots must not spam
 *   op=d, tombstones              -> nothing
 *   older than --max-age-min       -> nothing: a backlog replayed days later shouldn't email customers today
 *
 * Commit order: produce the batch, flush() (wait for broker acks), THEN commit the input offsets.
 * A crash in between re-produces the same notifications with the SAME notificationId; senders dedupe.
 */
public final class NotificationService implements Command, PollLoop.Handler {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    public static final String TOPIC = "shop.app.notifications";

    private final AppConfig config;
    private final String group;
    private final String from;
    private final int idleExitMs;
    private final int maxAgeMin;
    private final boolean replayDlq;
    private final boolean skipPoison;
    private final DebeziumEnvelopeParser parser = new DebeziumEnvelopeParser();
    private final AtomicInteger sendFailures = new AtomicInteger();
    private KafkaProducer<String, String> producer;
    private long published;
    private long skipped;

    public NotificationService(AppConfig config, Args args) {
        this.config = config;
        this.group = args.str("group", "notifier");
        this.from = args.str("from", "earliest");
        this.idleExitMs = args.integer("idle-exit-ms", 0);
        this.maxAgeMin = args.integer("max-age-min", 60);
        this.replayDlq = args.flag("replay-dlq");
        this.skipPoison = args.flag("skip-poison");
    }

    @Override
    public int run() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, group + "-producer");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        try (KafkaProducer<String, String> prod = new KafkaProducer<>(p)) {
            producer = prod;
            return replayDlq
                    ? DlqReplayer.run(config, group, this, skipPoison)
                    : PollLoop.topics(config, group, List.of("shop.cdc.shop.orders"), from, idleExitMs).run(this);
        }
    }

    @Override
    public void handle(ConsumerRecord<String, String> rec) throws Exception {
        String where = "orders p" + rec.partition() + "@" + rec.offset();
        ChangeEvent e;
        switch (parser.parse(rec.key(), rec.value())) {
            case ParseResult.Tombstone t -> {
                return;   // a tombstone carries no business event
            }
            case ParseResult.Invalid i -> throw new PoisonRecordException("unparseable CDC record: " + i.reason());
            case ParseResult.Change c -> e = c.event();
        }
        String type = notificationType(e);
        if (type == null) {
            skipped++;
            log.info("{} {}{} -> no notification", where, e.op().code(), e.isSnapshot() ? " (snapshot)" : "");
            return;
        }
        Instant occurred = Instant.ofEpochMilli(e.source().tsMs());
        if (Duration.between(occurred, Instant.now()).toMinutes() > maxAgeMin) {
            skipped++;
            log.info("{} {} is older than {} min -> no notification", where, type, maxAgeMin);
            return;
        }

        Notification n = new Notification(
                e.eventId() + "#" + type, type,
                Rows.requireLong(e.after(), "id"), Rows.requireLong(e.after(), "customer_id"),
                Rows.requireDecimal(e.after(), "total_amount"), Rows.optText(e.after(), "currency"),
                occurred.toString(), e.eventId());

        // Key = customer, so one customer's notifications stay in order (placed before shipped).
        ProducerRecord<String, String> out =
                new ProducerRecord<>(TOPIC, "customer-" + n.customerId(), JSON.writeValueAsString(n));
        out.headers().add("type", type.getBytes(StandardCharsets.UTF_8))
                .add("source-event-id", e.eventId().getBytes(StandardCharsets.UTF_8));
        producer.send(out, (md, ex) -> {
            if (ex != null) {
                sendFailures.incrementAndGet();
                log.error("publish failed for {}: {}", n.notificationId(), ex.toString());
            }
        });
        published++;
        log.info("{} {} -> {} for order {} customer {}", where, e.op().code(), type, n.orderId(), n.customerId());
    }

    /** null = this change is not a notification-worthy business event. */
    static String notificationType(ChangeEvent e) {
        if (e.op() == Op.CREATE) {
            return "ORDER_PLACED";
        }
        if (e.op() == Op.UPDATE) {
            String before = Rows.optText(e.before(), "status");
            String after = Rows.optText(e.after(), "status");
            return after != null && !after.equals(before) ? "ORDER_" + after : null;
        }
        return null;   // READ (snapshot), DELETE
    }

    @Override
    public void beforeCommit() {
        producer.flush();   // every send above is acknowledged (or failed) after this line
        if (sendFailures.get() > 0) {
            throw new IllegalStateException(sendFailures.get() + " notifications failed to publish");
        }
    }

    @Override
    public String stats() {
        return "published=" + published + " skipped=" + skipped;
    }
}

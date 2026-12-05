package lab.shop.notify;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.kafka.DlqReplayer;
import lab.shop.kafka.PoisonRecordException;
import lab.shop.kafka.PollLoop;
import lab.shop.sink.Sink;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads shop.app.notifications and "sends" EMAIL or SMS (it logs; no real provider).
 *
 * Run once per channel. Each channel uses its OWN consumer group (email-sender, sms-sender), so both
 * independently receive EVERY notification and keep their own offsets: a slow SMS gateway never delays
 * email, and adding a "push" channel later is just one more group.
 *
 * Idempotency: before sending, INSERT IGNORE into sink.notifications_sent with id = notificationId:CHANNEL.
 * 0 rows inserted = already sent -> skip. (With a real provider you'd also pass that id as the provider's
 * idempotency key, because "record then send" and "send then record" each leave a small crash window.)
 */
public final class NotificationSender implements Command, PollLoop.Handler {

    private static final Logger log = LoggerFactory.getLogger(NotificationSender.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> SMS_TYPES = Set.of("ORDER_SHIPPED", "ORDER_DELIVERED");

    private final AppConfig config;
    private final String channel;
    private final String group;
    private final String from;
    private final int idleExitMs;
    private final int contactWaitSec;
    private final boolean replayDlq;
    private final boolean skipPoison;
    private Sink sink;
    private Connection db;
    private long sent;
    private long duplicates;
    private long skipped;

    public NotificationSender(AppConfig config, Args args) {
        this.config = config;
        this.channel = args.str("channel", "email").toUpperCase();
        if (!channel.equals("EMAIL") && !channel.equals("SMS")) {
            throw new IllegalArgumentException("--channel must be email or sms");
        }
        this.group = args.str("group", channel.toLowerCase() + "-sender");
        this.from = args.str("from", "earliest");
        this.idleExitMs = args.integer("idle-exit-ms", 0);
        this.contactWaitSec = args.integer("contact-wait-sec", 5);
        this.replayDlq = args.flag("replay-dlq");
        this.skipPoison = args.flag("skip-poison");
    }

    @Override
    public int run() throws Exception {
        try {
            // Connect lazily in handle(): a database outage at start is retried, not fatal.
            return replayDlq
                    ? DlqReplayer.run(config, group, this, skipPoison)
                    : PollLoop.topics(config, group, List.of(NotificationService.TOPIC), from, idleExitMs).run(this);
        } finally {
            if (sink != null) {
                sink.close();
            }
        }
    }

    /** (Re)open the sink connection: at start, and after a TRANSIENT failure such as a MySQL restart. */
    @Override
    public void recover() throws SQLException {
        if (sink != null) {
            try {
                sink.close();
            } catch (SQLException ignored) {
                // already broken
            }
        }
        sink = null;
        db = null;
        sink = Sink.open(config);
        db = sink.connection();
    }

    @Override
    public void handle(ConsumerRecord<String, String> rec) throws Exception {
        if (db == null) {
            recover();
        }
        String where = "notifications p" + rec.partition() + "@" + rec.offset();
        Notification n;
        try {
            n = JSON.readValue(rec.value(), Notification.class);
        } catch (Exception bad) {
            throw new PoisonRecordException("unreadable notification: " + bad.getMessage(), bad);
        }
        if (channel.equals("SMS") && !SMS_TYPES.contains(n.type())) {
            skipped++;
            log.info("{} {} order {}: not an SMS event", where, n.type(), n.orderId());
            return;
        }

        Contact c = contact(n.customerId());
        String recipient = c == null ? null : channel.equals("EMAIL") ? c.email() : c.phone();
        if (c == null) {
            // Not projected (yet?). Dead-letter it: once the contact exists, `send --replay-dlq` delivers it.
            throw new PoisonRecordException("no contact for customer " + n.customerId() + " after waiting "
                    + contactWaitSec + " s (" + n.type() + " order " + n.orderId() + ")");
        }
        if (c.deleted() || recipient == null) {
            skipped++;
            log.warn("{} {} order {}: no {} for customer {} ({}), skipped", where, n.type(), n.orderId(),
                    channel.toLowerCase(), n.customerId(),
                    c.deleted() ? "customer deleted" : "none on file");
            return;
        }

        String sentId = n.notificationId() + ":" + channel;
        try (PreparedStatement ps = db.prepareStatement(
                "INSERT IGNORE INTO notifications_sent (notification_id, channel, recipient, template) VALUES (?,?,?,?)")) {
            ps.setString(1, sentId);
            ps.setString(2, channel);
            ps.setString(3, recipient);
            ps.setString(4, n.type());
            if (ps.executeUpdate() == 0) {
                duplicates++;
                log.info("{} DUPLICATE {} already sent, skipped", where, sentId);
                return;
            }
        }
        sent++;
        log.info("{} SEND {} to {}: {} (order {}, {} {})", where, channel, recipient, n.type(),
                n.orderId(), n.amount(), n.currency());
    }

    private record Contact(String email, String phone, boolean deleted) {
    }

    /**
     * Contacts come from a DIFFERENT topic (customers CDC, via the projector). Kafka gives no ordering
     * across topics, so a brand-new customer's order can arrive here before their contact row: wait briefly.
     */
    private Contact contact(long customerId) throws SQLException, InterruptedException {
        for (int attempt = 0; attempt <= contactWaitSec; attempt++) {
            try (PreparedStatement ps = db.prepareStatement(
                    "SELECT email, phone, deleted FROM customer_contacts WHERE customer_id = ?")) {
                ps.setLong(1, customerId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return new Contact(rs.getString(1), rs.getString(2), rs.getBoolean(3));
                    }
                }
            }
            if (attempt < contactWaitSec) {
                Thread.sleep(1000);
            }
        }
        return null;
    }

    @Override
    public String stats() {
        return "sent=" + sent + " duplicates=" + duplicates + " skipped=" + skipped;
    }
}

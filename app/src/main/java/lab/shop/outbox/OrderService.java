package lab.shop.outbox;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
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
 * A tiny "order service": the write side that OWNS the business events (M14).
 *
 *   place-order --customer 3 --amount 42.00 [--mode outbox|dual-write] [--crash before-commit|after-db-commit]
 *   ship-order  --order 2001
 *
 * --mode outbox (default): ONE database transaction writes the order AND its event row into shop.outbox_events.
 *     Debezium's Outbox Event Router publishes that row to shop.events.order. Commit = both, rollback/crash = neither.
 *     The outbox row is deleted in the same transaction (the event is already in the binlog), so the table stays
 *     empty; the router ignores the delete.
 * --mode dual-write (the anti-pattern): commit the order, THEN publish the event to Kafka directly. Two systems, two
 *     separate "commits": a crash in between leaves an order that no consumer ever hears about.
 *
 * --crash simulates kill -9 at the dangerous moment, so you can see which design survives it.
 */
public final class OrderService implements Command {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final AppConfig config;
    private final String action;
    private final String mode;
    private final String crash;
    private final long customerId;
    private final BigDecimal amount;
    private final long orderId;
    private final boolean keepOutboxRow;

    public OrderService(AppConfig config, Args args, String action) {
        this.config = config;
        this.action = action;
        this.mode = args.str("mode", "outbox");
        if (!mode.equals("outbox") && !mode.equals("dual-write")) {
            throw new IllegalArgumentException("--mode must be outbox or dual-write");
        }
        this.crash = args.str("crash", "none");
        if (!crash.equals("none") && !crash.equals("before-commit") && !crash.equals("after-db-commit")) {
            throw new IllegalArgumentException("--crash must be before-commit or after-db-commit");
        }
        this.customerId = args.integer("customer", 3);
        this.amount = new BigDecimal(args.str("amount", "42.00"));
        this.orderId = args.integer("order", 0);
        this.keepOutboxRow = args.flag("keep-outbox-row");
    }

    @Override
    public int run() throws Exception {
        config.requireShop();
        try (Connection db = DriverManager.getConnection(config.shopJdbcUrl(), config.sinkUser(), config.sinkPassword())) {
            db.setAutoCommit(false);
            return action.equals("place") ? place(db) : ship(db);
        }
    }

    private int place(Connection db) throws Exception {
        long id = nextOrderId(db);
        String eventId = UUID.randomUUID().toString();
        ObjectNode event = OrderEvents.placed(eventId, id, customerId, amount, "USD", Instant.now());

        try (PreparedStatement ps = db.prepareStatement(
                "INSERT INTO orders (id, customer_id, status, total_amount, currency) VALUES (?, ?, 'PLACED', ?, 'USD')")) {
            ps.setLong(1, id);
            ps.setLong(2, customerId);
            ps.setBigDecimal(3, amount);
            ps.executeUpdate();
        }

        if (mode.equals("outbox")) {
            writeOutbox(db, eventId, id, "ORDER_PLACED", event);
            crashIf("before-commit", "order " + id + " and its event are written but NOT committed");
            db.commit();   // the order and the event become visible TOGETHER, or not at all
            log.info("order {} PLACED: order + ORDER_PLACED event committed in ONE transaction (event {})", id, eventId);
            return 0;
        }

        // dual-write: two independent commits
        crashIf("before-commit", "order " + id + " written but NOT committed");
        db.commit();
        log.info("order {} committed to MySQL", id);
        crashIf("after-db-commit", "order " + id + " is COMMITTED, its event was never published");
        publishDirectly(eventId, id, "ORDER_PLACED", event);
        log.info("order {} ORDER_PLACED published to Kafka directly (second, separate write)", id);
        return 0;
    }

    private int ship(Connection db) throws Exception {
        if (orderId <= 0) {
            throw new IllegalArgumentException("--order is required");
        }
        String eventId = UUID.randomUUID().toString();
        try (PreparedStatement ps = db.prepareStatement(
                "UPDATE orders SET status = 'SHIPPED' WHERE id = ? AND status IN ('PLACED', 'PAID')")) {
            ps.setLong(1, orderId);
            if (ps.executeUpdate() == 0) {
                db.rollback();
                log.error("order {} not found or not shippable: nothing written, no event", orderId);
                return 3;
            }
        }
        writeOutbox(db, eventId, orderId, "ORDER_SHIPPED", OrderEvents.shipped(eventId, orderId, Instant.now()));
        crashIf("before-commit", "status change and event written but NOT committed");
        db.commit();
        log.info("order {} SHIPPED: status + ORDER_SHIPPED event committed in ONE transaction (event {})", orderId, eventId);
        return 0;
    }

    /** The outbox write: insert the event row (and, by default, delete it again in the same transaction). */
    private void writeOutbox(Connection db, String eventId, long aggregateId, String type, ObjectNode payload)
            throws SQLException {
        try (PreparedStatement ps = db.prepareStatement(
                "INSERT INTO outbox_events (id, aggregate_type, aggregate_id, type, payload) VALUES (?, ?, ?, ?, ?)")) {
            ps.setString(1, eventId);
            ps.setString(2, OrderEvents.AGGREGATE);
            ps.setString(3, String.valueOf(aggregateId));
            ps.setString(4, type);
            ps.setString(5, payload.toString());
            ps.executeUpdate();
        }
        if (!keepOutboxRow) {
            // The INSERT is already in the binlog when this transaction commits; deleting the row keeps the
            // table from growing forever. The router publishes the insert and ignores the delete.
            try (PreparedStatement ps = db.prepareStatement("DELETE FROM outbox_events WHERE id = ?")) {
                ps.setString(1, eventId);
                ps.executeUpdate();
            }
        }
    }

    /** Dual-write only: the anti-pattern's second, independent write. Same format as the router produces. */
    private void publishDirectly(String eventId, long aggregateId, String type, ObjectNode payload) throws Exception {
        Properties p = config.kafkaClientProperties();
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            ProducerRecord<String, String> rec = new ProducerRecord<>(OrderEvents.TOPIC, String.valueOf(aggregateId),
                    payload.toString());
            rec.headers().add("id", eventId.getBytes(StandardCharsets.UTF_8))
                    .add("eventType", type.getBytes(StandardCharsets.UTF_8));
            producer.send(rec).get();
        }
    }

    /** Orders created by the service start at 2001, so they're easy to tell apart from the seed data. */
    private static long nextOrderId(Connection db) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT GREATEST(COALESCE(MAX(id), 0) + 1, 2001) FROM orders");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private void crashIf(String point, String state) {
        if (crash.equals(point)) {
            log.error("CRASH ({}): {}. Halting like kill -9.", point, state);
            System.out.flush();
            Runtime.getRuntime().halt(137);
        }
    }
}

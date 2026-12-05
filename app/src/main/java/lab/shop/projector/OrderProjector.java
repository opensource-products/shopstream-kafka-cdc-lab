package lab.shop.projector;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import lab.shop.Command;
import lab.shop.cdc.ChangeEvent;
import lab.shop.cdc.DebeziumEnvelopeParser;
import lab.shop.cdc.Op;
import lab.shop.cdc.ParseResult;
import lab.shop.cdc.Rows;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.kafka.PollLoop;
import lab.shop.sink.Sink;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Projects CDC rows into a downstream READ MODEL in the `sink` database:
 *
 *   shop.cdc.shop.orders     -> sink.order_state (one row per order)  -> sink.customer_order_summary
 *   shop.cdc.shop.customers  -> sink.customer_contacts                (used by the notification senders)
 *   shop.cdc.shop.invoices   -> sink.invoice_ledger                   (counted by wait-batch, read by report; M7)
 *
 * IDEMPOTENT CONSUMER: each change is applied in ONE database transaction together with an insert into
 * sink.processed_events(consumer_group, event_id). If the event was already applied (Kafka re-delivery
 * after a crash, a replay, Debezium re-sending after a restart), the insert finds the id and the whole
 * change is skipped. The dedup record and the effect commit or roll back together, so they can't disagree.
 */
public final class OrderProjector implements Command, PollLoop.Handler {

    private static final Logger log = LoggerFactory.getLogger(OrderProjector.class);
    static final List<String> TOPICS =
            List.of("shop.cdc.shop.orders", "shop.cdc.shop.customers", "shop.cdc.shop.invoices");

    private final AppConfig config;
    private final String group;
    private final String from;
    private final int idleExitMs;
    private final DebeziumEnvelopeParser parser = new DebeziumEnvelopeParser();
    private Connection db;
    private long applied;
    private long duplicates;
    private long tombstones;
    private long invalid;

    public OrderProjector(AppConfig config, Args args) {
        this.config = config;
        this.group = args.str("group", "projector");
        this.from = args.str("from", "earliest");
        this.idleExitMs = args.integer("idle-exit-ms", 0);
    }

    @Override
    public int run() throws Exception {
        try (Sink sink = Sink.open(config)) {
            db = sink.connection();
            db.setAutoCommit(false);
            return PollLoop.topics(config, group, TOPICS, from, idleExitMs).run(this);
        }
    }

    @Override
    public void handle(ConsumerRecord<String, String> rec) throws SQLException {
        String where = rec.topic().replace("shop.cdc.shop.", "") + " p" + rec.partition() + "@" + rec.offset();
        switch (parser.parse(rec.key(), rec.value())) {
            case ParseResult.Tombstone t -> {
                // The 'd' event before it already did the work. Tombstones exist for log compaction.
                tombstones++;
                log.info("{} tombstone key={} (nothing to do)", where, t.key());
            }
            case ParseResult.Invalid i -> {
                invalid++;
                log.warn("{} INVALID, skipped: {}", where, i.reason());
            }
            case ParseResult.Change c -> apply(where, c.event());
        }
    }

    private void apply(String where, ChangeEvent e) throws SQLException {
        try {
            if (!markProcessed(e.eventId())) {
                db.rollback();
                duplicates++;
                log.info("{} {} DUPLICATE {}, skipped", where, e.op().code(), e.eventId());
                return;
            }
            String effect = switch (e.table()) {
                case "orders" -> applyOrder(e);
                case "customers" -> applyCustomer(e);
                case "invoices" -> applyInvoice(e);
                default -> "ignored table";
            };
            db.commit();
            applied++;
            log.info("{} {}{} -> {}", where, e.op().code(), e.isSnapshot() ? "(snapshot)" : "", effect);
        } catch (Rows.MissingColumnException schemaMismatch) {
            // The row doesn't have the shape we were written for (e.g. a column was renamed).
            db.rollback();
            invalid++;
            log.warn("{} INVALID row, skipped: {}", where, schemaMismatch.getMessage());
        } catch (SQLException dbProblem) {
            db.rollback();
            throw dbProblem;   // infrastructure: don't commit offsets, let the loop stop
        }
    }

    /** INSERT IGNORE returns 0 rows when (group, event_id) already exists. */
    private boolean markProcessed(String eventId) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement(
                "INSERT IGNORE INTO processed_events (consumer_group, event_id) VALUES (?, ?)")) {
            ps.setString(1, group);
            ps.setString(2, eventId);
            return ps.executeUpdate() == 1;
        }
    }

    private String applyOrder(ChangeEvent e) throws SQLException {
        if (e.op() == Op.DELETE) {
            long orderId = Rows.requireLong(e.before(), "id");
            long customerId = Rows.requireLong(e.before(), "customer_id");
            exec("UPDATE order_state SET deleted = TRUE WHERE order_id = ?", orderId);
            return "order " + orderId + " deleted; " + recompute(customerId);
        }
        JsonNode row = e.after();
        long orderId = Rows.requireLong(row, "id");
        long customerId = Rows.requireLong(row, "customer_id");
        String status = Rows.requireText(row, "status");
        BigDecimal total = Rows.requireDecimal(row, "total_amount");
        try (PreparedStatement ps = db.prepareStatement("""
                INSERT INTO order_state (order_id, customer_id, status, total_amount, deleted)
                VALUES (?, ?, ?, ?, FALSE) AS n
                ON DUPLICATE KEY UPDATE customer_id = n.customer_id, status = n.status,
                                        total_amount = n.total_amount, deleted = FALSE""")) {
            ps.setLong(1, orderId);
            ps.setLong(2, customerId);
            ps.setString(3, status);
            ps.setBigDecimal(4, total);
            ps.executeUpdate();
        }
        String change = e.op() == Op.UPDATE && e.before() != null
                ? Rows.optText(e.before(), "status") + "->" + status : status;
        String summary = recompute(customerId);
        // An update can move an order to another customer: fix the old customer's summary too.
        if (e.op() == Op.UPDATE && e.before() != null && e.before().has("customer_id")
                && Rows.requireLong(e.before(), "customer_id") != customerId) {
            summary += "; " + recompute(Rows.requireLong(e.before(), "customer_id"));
        }
        return "order " + orderId + " " + change + "; " + summary;
    }

    /**
     * Rebuild one customer's summary from order_state. Recomputing (instead of "count = count + 1")
     * is itself idempotent: running it twice gives the same answer.
     */
    private String recompute(long customerId) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("""
                INSERT INTO customer_order_summary (customer_id, order_count, lifetime_value, last_order_id, last_status)
                SELECT * FROM (
                  SELECT ? AS cid,
                         COUNT(*) AS cnt,
                         COALESCE(SUM(CASE WHEN status <> 'CANCELLED' THEN total_amount END), 0) AS ltv,
                         MAX(order_id) AS last_id,
                         (SELECT status FROM order_state WHERE customer_id = ? AND NOT deleted
                          ORDER BY order_id DESC LIMIT 1) AS last_st
                  FROM order_state WHERE customer_id = ? AND NOT deleted) AS s
                ON DUPLICATE KEY UPDATE order_count = s.cnt, lifetime_value = s.ltv,
                                        last_order_id = s.last_id, last_status = s.last_st""")) {
            ps.setLong(1, customerId);
            ps.setLong(2, customerId);
            ps.setLong(3, customerId);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT order_count, lifetime_value FROM customer_order_summary WHERE customer_id = ?")) {
            ps.setLong(1, customerId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return "customer " + customerId + " summary{orders=" + rs.getInt(1) + ", ltv=" + rs.getBigDecimal(2) + "}";
            }
        }
    }

    private String applyCustomer(ChangeEvent e) throws SQLException {
        if (e.op() == Op.DELETE) {
            long id = Rows.requireLong(e.before(), "id");
            exec("UPDATE customer_contacts SET deleted = TRUE WHERE customer_id = ?", id);
            return "contact " + id + " marked deleted";
        }
        JsonNode row = e.after();
        long id = Rows.requireLong(row, "id");
        try (PreparedStatement ps = db.prepareStatement("""
                INSERT INTO customer_contacts (customer_id, email, phone, marketing_opt_in, deleted)
                VALUES (?, ?, ?, ?, FALSE) AS n
                ON DUPLICATE KEY UPDATE email = n.email, phone = n.phone,
                                        marketing_opt_in = n.marketing_opt_in, deleted = FALSE""")) {
            ps.setLong(1, id);
            ps.setString(2, Rows.optText(row, "email"));
            ps.setString(3, Rows.optText(row, "phone"));
            ps.setBoolean(4, Rows.optBool(row, "marketing_opt_in", false));
            ps.executeUpdate();
        }
        return "contact " + id + " upserted (phone=" + Rows.optText(row, "phone") + ")";
    }

    /** Invoices -> sink.invoice_ledger (M7). The batch waiter counts these rows per batch_id. */
    private String applyInvoice(ChangeEvent e) throws SQLException {
        if (e.op() == Op.DELETE) {
            long id = Rows.requireLong(e.before(), "id");
            exec("DELETE FROM invoice_ledger WHERE invoice_id = ?", id);
            return "invoice " + id + " removed from ledger";
        }
        JsonNode row = e.after();
        long id = Rows.requireLong(row, "id");
        String batch = Rows.optText(row, "batch_id");
        try (PreparedStatement ps = db.prepareStatement("""
                INSERT INTO invoice_ledger (invoice_id, order_id, batch_id, invoice_number, amount, status)
                VALUES (?, ?, ?, ?, ?, ?) AS n
                ON DUPLICATE KEY UPDATE order_id = n.order_id, batch_id = n.batch_id,
                  invoice_number = n.invoice_number, amount = n.amount, status = n.status""")) {
            ps.setLong(1, id);
            ps.setLong(2, Rows.requireLong(row, "order_id"));
            ps.setString(3, batch);
            ps.setString(4, Rows.requireText(row, "invoice_number"));
            ps.setBigDecimal(5, Rows.requireDecimal(row, "amount"));
            ps.setString(6, Rows.requireText(row, "status"));
            ps.executeUpdate();
        }
        return "invoice " + id + " (" + Rows.requireText(row, "invoice_number") + ", batch=" + batch + ") in ledger";
    }

    private void exec(String sql, long id) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement(sql)) {
            ps.setLong(1, id);
            ps.executeUpdate();
        }
    }

    @Override
    public String stats() {
        return "applied=" + applied + " duplicates=" + duplicates + " tombstones=" + tombstones + " invalid=" + invalid;
    }
}

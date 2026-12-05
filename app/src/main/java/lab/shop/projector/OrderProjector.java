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
import lab.shop.kafka.DlqReplayer;
import lab.shop.kafka.PoisonRecordException;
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
    private final String rejectStatus;
    private final boolean replayDlq;
    private final boolean skipPoison;
    private final int retryBudgetSec;
    private Sink sink;
    private Connection db;
    private long applied;
    private long duplicates;
    private long stale;
    private long tombstones;

    public OrderProjector(AppConfig config, Args args) {
        this.config = config;
        this.group = args.str("group", "projector");
        this.from = args.str("from", "earliest");
        this.idleExitMs = args.integer("idle-exit-ms", 0);
        // M9: simulate a BUG in this consumer: rows with this order status can't be handled.
        this.rejectStatus = args.str("reject-status", null);
        this.replayDlq = args.flag("replay-dlq");
        this.skipPoison = args.flag("skip-poison");
        this.retryBudgetSec = args.integer("retry-budget-sec", 60);
    }

    @Override
    public int run() throws Exception {
        try {
            // No connect() here: the first handle() connects. If MySQL is down at start, that failure is
            // TRANSIENT and gets retried like any other outage, instead of crashing the service.
            return replayDlq
                    ? DlqReplayer.run(config, group, this, skipPoison)
                    : PollLoop.topics(config, group, TOPICS, from, idleExitMs).retryBudgetSec(retryBudgetSec).run(this);
        } finally {
            if (sink != null) {
                sink.close();
            }
        }
    }

    private void connect() throws SQLException {
        sink = Sink.open(config);
        db = sink.connection();
        db.setAutoCommit(false);
    }

    /** After a TRANSIENT failure (e.g. MySQL restarted) the old connection is dead: open a new one. */
    @Override
    public void recover() throws SQLException {
        try {
            if (sink != null) {
                sink.close();
            }
        } catch (SQLException ignored) {
            // the old connection is already broken; nothing to close cleanly
        }
        sink = null;
        db = null;
        connect();
        log.info("connected to the sink database");
    }

    @Override
    public void handle(ConsumerRecord<String, String> rec) throws SQLException {
        if (db == null) {
            recover();
        }
        String where = rec.topic().replace("shop.cdc.shop.", "") + " p" + rec.partition() + "@" + rec.offset();
        switch (parser.parse(rec.key(), rec.value())) {
            case ParseResult.Tombstone t -> {
                // The 'd' event before it already did the work. Tombstones exist for log compaction.
                tombstones++;
                log.info("{} tombstone key={} (nothing to do)", where, t.key());
            }
            // Bad data is the RECORD's fault: PollLoop dead-letters it and moves on.
            case ParseResult.Invalid i -> throw new PoisonRecordException("unparseable CDC record: " + i.reason());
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
        } catch (RuntimeException | SQLException failure) {
            // Undo the processed_events marker too: the change was NOT applied.
            // RuntimeExceptions (MissingColumnException, PoisonRecordException) go to the DLQ;
            // SQLExceptions are retried or stop the loop (PollLoop decides by Failures.classify).
            rollbackQuietly();
            throw failure;
        }
    }

    private void rollbackQuietly() {
        try {
            db.rollback();
        } catch (SQLException ignored) {
            // connection already gone; the transaction is rolled back by the server anyway
        }
    }

    /**
     * Stale-event guard: true if the stored row came from a LATER binlog position than this event.
     * Normal processing is in order, so this only fires when an old event arrives late: a dead letter
     * replayed after newer changes, or an offset reset that skipped ahead and came back.
     */
    private boolean isStale(String table, String idColumn, long id, ChangeEvent e) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement(
                "SELECT source_version FROM " + table + " WHERE " + idColumn + " = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getString(1) != null && e.sourceVersion().compareTo(rs.getString(1)) < 0) {
                    stale++;
                    return true;
                }
            }
        }
        return false;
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
            if (isStale("order_state", "order_id", orderId, e)) {
                return "STALE delete of order " + orderId + " (a newer change is already applied), ignored";
            }
            try (PreparedStatement ps = db.prepareStatement(
                    "UPDATE order_state SET deleted = TRUE, source_version = ? WHERE order_id = ?")) {
                ps.setString(1, e.sourceVersion());
                ps.setLong(2, orderId);
                ps.executeUpdate();
            }
            return "order " + orderId + " deleted; " + recompute(customerId);
        }
        JsonNode row = e.after();
        long orderId = Rows.requireLong(row, "id");
        long customerId = Rows.requireLong(row, "customer_id");
        String status = Rows.requireText(row, "status");
        BigDecimal total = Rows.requireDecimal(row, "total_amount");
        if (status.equals(rejectStatus)) {
            throw new PoisonRecordException("simulated bug: projector can't handle status " + status
                    + " (--reject-status) for order " + orderId);
        }
        if (isStale("order_state", "order_id", orderId, e)) {
            return "STALE " + status + " for order " + orderId + " (a newer change is already applied), ignored";
        }
        try (PreparedStatement ps = db.prepareStatement("""
                INSERT INTO order_state (order_id, customer_id, status, total_amount, deleted, source_version)
                VALUES (?, ?, ?, ?, FALSE, ?) AS n
                ON DUPLICATE KEY UPDATE customer_id = n.customer_id, status = n.status,
                                        total_amount = n.total_amount, deleted = FALSE,
                                        source_version = n.source_version""")) {
            ps.setLong(1, orderId);
            ps.setLong(2, customerId);
            ps.setString(3, status);
            ps.setBigDecimal(4, total);
            ps.setString(5, e.sourceVersion());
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
            if (isStale("customer_contacts", "customer_id", id, e)) {
                return "STALE delete of contact " + id + ", ignored";
            }
            try (PreparedStatement ps = db.prepareStatement(
                    "UPDATE customer_contacts SET deleted = TRUE, source_version = ? WHERE customer_id = ?")) {
                ps.setString(1, e.sourceVersion());
                ps.setLong(2, id);
                ps.executeUpdate();
            }
            return "contact " + id + " marked deleted";
        }
        JsonNode row = e.after();
        long id = Rows.requireLong(row, "id");
        if (isStale("customer_contacts", "customer_id", id, e)) {
            return "STALE update of contact " + id + ", ignored";
        }
        try (PreparedStatement ps = db.prepareStatement("""
                INSERT INTO customer_contacts (customer_id, email, phone, marketing_opt_in, deleted, source_version)
                VALUES (?, ?, ?, ?, FALSE, ?) AS n
                ON DUPLICATE KEY UPDATE email = n.email, phone = n.phone, marketing_opt_in = n.marketing_opt_in,
                                        deleted = FALSE, source_version = n.source_version""")) {
            ps.setLong(1, id);
            ps.setString(2, Rows.optText(row, "email"));
            ps.setString(3, Rows.optText(row, "phone"));
            ps.setBoolean(4, Rows.optBool(row, "marketing_opt_in", false));
            ps.setString(5, e.sourceVersion());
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
        return "applied=" + applied + " duplicates=" + duplicates + " stale=" + stale + " tombstones=" + tombstones;
    }
}

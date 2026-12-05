package lab.shop.sink;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import lab.shop.config.AppConfig;

/**
 * One JDBC connection to the downstream `sink` database. Each consumer is single-threaded,
 * so one connection is enough (no pool to explain).
 */
public final class Sink implements AutoCloseable {

    private final Connection conn;

    private Sink(Connection conn) {
        this.conn = conn;
    }

    public static Sink open(AppConfig config) throws SQLException {
        config.requireSink();
        Connection c = DriverManager.getConnection(config.sinkJdbcUrl(), config.sinkUser(), config.sinkPassword());
        Sink s = new Sink(c);
        s.ensureSchema();
        return s;
    }

    public Connection connection() {
        return conn;
    }

    /**
     * Tables added after the stack was first created. MySQL init scripts only run on an empty
     * volume, so a consumer that owns a table creates it idempotently. (Fresh stacks get it from
     * docker/mysql/init/04-sink-schema.sql too.)
     */
    private void ensureSchema() throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE IF NOT EXISTS customer_contacts (
                  customer_id      BIGINT       NOT NULL PRIMARY KEY,
                  email            VARCHAR(255) NULL,
                  phone            VARCHAR(32)  NULL,
                  marketing_opt_in BOOLEAN      NOT NULL DEFAULT FALSE,
                  deleted          BOOLEAN      NOT NULL DEFAULT FALSE,
                  updated_at       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
                )""");
            st.execute("""
                CREATE TABLE IF NOT EXISTS invoice_ledger (
                  invoice_id     BIGINT        NOT NULL PRIMARY KEY,
                  order_id       BIGINT        NOT NULL,
                  batch_id       VARCHAR(64)   NULL,
                  invoice_number VARCHAR(32)   NOT NULL,
                  amount         DECIMAL(12,2) NOT NULL,
                  status         VARCHAR(16)   NOT NULL,
                  projected_at   TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
                  KEY idx_ledger_batch (batch_id)
                )""");
        }
        // M9 stale-event guard: remember which binlog position each row came from.
        addColumnIfMissing("order_state", "source_version", "VARCHAR(64) NULL");
        addColumnIfMissing("customer_contacts", "source_version", "VARCHAR(64) NULL");
    }

    /** MySQL has no "ADD COLUMN IF NOT EXISTS", so check information_schema first. */
    private void addColumnIfMissing(String table, String column, String definition) throws SQLException {
        try (var ps = conn.prepareStatement("""
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?""")) {
            ps.setString(1, table);
            ps.setString(2, column);
            try (var rs = ps.executeQuery()) {
                rs.next();
                if (rs.getInt(1) > 0) {
                    return;
                }
            }
        }
        try (Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE " + table + " ADD COLUMN " + column + " " + definition);
        }
    }

    @Override
    public void close() throws SQLException {
        conn.close();
    }
}

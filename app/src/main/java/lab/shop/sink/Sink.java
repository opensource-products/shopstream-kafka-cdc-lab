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
    }

    @Override
    public void close() throws SQLException {
        conn.close();
    }
}

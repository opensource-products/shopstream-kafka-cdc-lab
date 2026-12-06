package lab.shop.config;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Process-wide settings, read from environment variables and validated at startup.
 * Every problem is collected and reported at once, so you fix them all in one go.
 *
 * @param bootstrapServers KAFKA_BOOTSTRAP_SERVERS: kafka:29092 (PLAINTEXT) or kafka:29094 (SASL, M11)
 * @param outDir           OUT_DIR: where M4 consumers write their "processed" log (mounted from ./out)
 * @param sinkJdbcUrl      SINK_JDBC_URL: the downstream database the M6+ services write to (optional)
 * @param sinkUser         SINK_USER
 * @param sinkPassword     SINK_PASSWORD (demo-only; passed by name from .env, never on a command line)
 * @param saslUsername     KAFKA_SASL_USERNAME (M11): if set, every Kafka client authenticates with SCRAM
 * @param saslPassword     KAFKA_SASL_PASSWORD (M11)
 * @param shopJdbcUrl      SHOP_JDBC_URL (M14): the SOURCE database, for the order service that writes orders
 *                         and their outbox events. Same app user as the sink (it has DML rights on shop.*).
 */
public record AppConfig(String bootstrapServers, Path outDir,
                        String sinkJdbcUrl, String sinkUser, String sinkPassword,
                        String saslUsername, String saslPassword, String shopJdbcUrl) {

    public static AppConfig fromEnv(Map<String, String> env) {
        List<String> problems = new ArrayList<>();

        String bootstrap = env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").trim();
        if (bootstrap.isEmpty() || !bootstrap.contains(":")) {
            problems.add("KAFKA_BOOTSTRAP_SERVERS must be host:port[,host:port], got '" + bootstrap + "'");
        }

        Path out = Path.of(env.getOrDefault("OUT_DIR", "/out"));
        if (!Files.isDirectory(out) || !Files.isWritable(out)) {
            problems.add("OUT_DIR " + out + " must be an existing writable directory");
        }

        String url = env.get("SINK_JDBC_URL");
        if (url != null && !url.startsWith("jdbc:mysql://")) {
            problems.add("SINK_JDBC_URL must start with jdbc:mysql://, got '" + url + "'");
        }
        String shopUrl = env.get("SHOP_JDBC_URL");
        if (shopUrl != null && !shopUrl.startsWith("jdbc:mysql://")) {
            problems.add("SHOP_JDBC_URL must start with jdbc:mysql://, got '" + shopUrl + "'");
        }

        String saslUser = blankToNull(env.get("KAFKA_SASL_USERNAME"));
        String saslPassword = blankToNull(env.get("KAFKA_SASL_PASSWORD"));
        problems.addAll(validateSasl(saslUser, saslPassword));

        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", problems));
        }
        return new AppConfig(bootstrap, out, url, env.get("SINK_USER"), env.get("SINK_PASSWORD"),
                saslUser, saslPassword, shopUrl);
    }

    /** The values go into a JAAS line in double quotes, so quotes/backslashes would break (or inject) it. */
    static List<String> validateSasl(String user, String password) {
        List<String> problems = new ArrayList<>();
        if (user == null && password == null) {
            return problems;
        }
        if (user == null || password == null) {
            problems.add("KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD must be set together");
            return problems;
        }
        if (!user.matches("[A-Za-z0-9._-]{1,64}")) {
            problems.add("KAFKA_SASL_USERNAME may only contain letters, digits, '.', '_', '-'");
        }
        if (password.contains("\"") || password.contains("\\")) {
            problems.add("KAFKA_SASL_PASSWORD must not contain double quotes or backslashes");
        }
        return problems;
    }

    /**
     * Connection settings for EVERY Kafka client in the app (consumers, producers, admin): one place, so no
     * client can accidentally skip authentication. Without SASL settings: plain bootstrap (milestones 1-10).
     */
    public Properties kafkaClientProperties() {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrapServers);
        if (saslUsername != null) {
            // SASL_PLAINTEXT: authenticated, NOT encrypted. Production: SASL_SSL plus truststore settings.
            p.put("security.protocol", "SASL_PLAINTEXT");
            p.put("sasl.mechanism", "SCRAM-SHA-512");
            p.put("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required "
                    + "username=\"" + saslUsername + "\" password=\"" + saslPassword + "\";");
        }
        return p;
    }

    /** Who this process connects to Kafka as, for log lines. */
    public String kafkaPrincipal() {
        return saslUsername == null ? "ANONYMOUS (PLAINTEXT)" : "User:" + saslUsername + " (SASL/SCRAM)";
    }

    /** Commands that write to the sink call this first: fail fast with a clear message. */
    public AppConfig requireSink() {
        if (sinkJdbcUrl == null || sinkUser == null || sinkPassword == null) {
            throw new IllegalArgumentException("SINK_JDBC_URL, SINK_USER and SINK_PASSWORD must be set "
                    + "(scripts/app.sh sets them from .env)");
        }
        return this;
    }

    /** The order service (M14) writes to the shop database: fail fast if it isn't configured. */
    public AppConfig requireShop() {
        if (shopJdbcUrl == null || sinkUser == null || sinkPassword == null) {
            throw new IllegalArgumentException("SHOP_JDBC_URL, SINK_USER and SINK_PASSWORD must be set "
                    + "(scripts/app.sh sets them from .env)");
        }
        return this;
    }

    /**
     * A record's generated toString() prints EVERY component, passwords included, so a stray
     * log.info("{}", config) would leak them. Mask secrets explicitly.
     */
    @Override
    public String toString() {
        return "AppConfig[bootstrapServers=" + bootstrapServers + ", outDir=" + outDir + ", sinkJdbcUrl=" + sinkJdbcUrl
                + ", sinkUser=" + sinkUser + ", sinkPassword=" + mask(sinkPassword)
                + ", saslUsername=" + saslUsername + ", saslPassword=" + mask(saslPassword)
                + ", shopJdbcUrl=" + shopJdbcUrl + "]";
    }

    private static String mask(String secret) {
        return secret == null ? "null" : "****";
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.trim();
    }
}

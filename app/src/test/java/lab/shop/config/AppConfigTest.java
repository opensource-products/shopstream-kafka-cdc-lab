package lab.shop.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class AppConfigTest {

    private static final Path OUT = tempDir();

    private static Path tempDir() {
        try {
            Path p = java.nio.file.Files.createTempDirectory("appconfig-test");
            p.toFile().deleteOnExit();
            return p;
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private Map<String, String> env(String... kv) {
        java.util.HashMap<String, String> m = new java.util.HashMap<>();
        m.put("OUT_DIR", OUT.toString());
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    @Test
    void plaintextByDefault() {
        AppConfig c = AppConfig.fromEnv(env());
        Properties p = c.kafkaClientProperties();
        assertEquals("kafka:29092", p.getProperty("bootstrap.servers"));
        assertNull(p.getProperty("security.protocol"));
        assertEquals("ANONYMOUS (PLAINTEXT)", c.kafkaPrincipal());
    }

    @Test
    void saslSettingsWhenCredentialsGiven() {
        AppConfig c = AppConfig.fromEnv(env("KAFKA_BOOTSTRAP_SERVERS", "kafka:29094",
                "KAFKA_SASL_USERNAME", "projector", "KAFKA_SASL_PASSWORD", "s3cret"));
        Properties p = c.kafkaClientProperties();
        assertEquals("kafka:29094", p.getProperty("bootstrap.servers"));
        assertEquals("SASL_PLAINTEXT", p.getProperty("security.protocol"));
        assertEquals("SCRAM-SHA-512", p.getProperty("sasl.mechanism"));
        assertEquals("org.apache.kafka.common.security.scram.ScramLoginModule required "
                + "username=\"projector\" password=\"s3cret\";", p.getProperty("sasl.jaas.config"));
        assertEquals("User:projector (SASL/SCRAM)", c.kafkaPrincipal());
    }

    @Test
    void toStringNeverPrintsPasswords() {
        AppConfig c = AppConfig.fromEnv(env("SINK_PASSWORD", "db-secret",
                "KAFKA_SASL_USERNAME", "projector", "KAFKA_SASL_PASSWORD", "kafka-secret"));
        String s = c.toString();
        assertFalse(s.contains("db-secret"), s);
        assertFalse(s.contains("kafka-secret"), s);
        assertTrue(s.contains("saslUsername=projector"), s);
        assertTrue(s.contains("sinkPassword=****"), s);
        assertTrue(AppConfig.fromEnv(env()).toString().contains("saslPassword=null"));
    }

    @Test
    void saslValidation() {
        assertTrue(AppConfig.validateSasl(null, null).isEmpty());
        assertTrue(AppConfig.validateSasl("projector", "pw").isEmpty());
        assertEquals(1, AppConfig.validateSasl("projector", null).size());
        assertEquals(1, AppConfig.validateSasl(null, "pw").size());
        assertEquals(1, AppConfig.validateSasl("bad user\"", "pw").size());
        assertEquals(1, AppConfig.validateSasl("projector", "pw\" evil=\"x").size());
        assertEquals(1, AppConfig.validateSasl("projector", "back\\slash").size());
        // blank values count as "not set"
        assertNull(AppConfig.fromEnv(env("KAFKA_SASL_USERNAME", " ", "KAFKA_SASL_PASSWORD", "")).saslUsername());
        assertThrows(IllegalArgumentException.class,
                () -> AppConfig.fromEnv(env("KAFKA_SASL_USERNAME", "projector")));
    }

    @Test
    void requireSinkNeedsAllThreeSettings() {
        AppConfig full = AppConfig.fromEnv(env("SINK_JDBC_URL", "jdbc:mysql://mysql:3306/sink",
                "SINK_USER", "shopapp", "SINK_PASSWORD", "pw"));
        assertEquals(full, full.requireSink());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(
                env("SINK_USER", "shopapp", "SINK_PASSWORD", "pw")).requireSink());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(
                env("SINK_JDBC_URL", "jdbc:mysql://x", "SINK_PASSWORD", "pw")).requireSink());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(
                env("SINK_JDBC_URL", "jdbc:mysql://x", "SINK_USER", "shopapp")).requireSink());
    }

    @Test
    void requireShopNeedsUrlAndCredentials() {
        AppConfig ok = AppConfig.fromEnv(env("SHOP_JDBC_URL", "jdbc:mysql://mysql:3306/shop",
                "SINK_USER", "shopapp", "SINK_PASSWORD", "pw"));
        assertEquals(ok, ok.requireShop());
        assertTrue(ok.toString().contains("shopJdbcUrl=jdbc:mysql://mysql:3306/shop"));
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(
                env("SINK_USER", "shopapp", "SINK_PASSWORD", "pw")).requireShop());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(
                env("SHOP_JDBC_URL", "jdbc:mysql://x", "SINK_PASSWORD", "pw")).requireShop());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(
                env("SHOP_JDBC_URL", "jdbc:mysql://x", "SINK_USER", "shopapp")).requireShop());
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(env("SHOP_JDBC_URL", "oracle:x")));
    }

    @Test
    void otherValidation() {
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(env("KAFKA_BOOTSTRAP_SERVERS", "nohostport")));
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(env("SINK_JDBC_URL", "jdbc:postgresql://x")));
        assertThrows(IllegalArgumentException.class, () -> AppConfig.fromEnv(env()).requireSink());
    }
}

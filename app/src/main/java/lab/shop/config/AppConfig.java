package lab.shop.config;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Process-wide settings, read from environment variables and validated at startup.
 * Every problem is collected and reported at once, so you fix them all in one go.
 *
 * @param bootstrapServers KAFKA_BOOTSTRAP_SERVERS: kafka:29092 inside Docker (INTERNAL listener)
 * @param outDir           OUT_DIR: where M4 consumers write their "processed" log (mounted from ./out)
 * @param sinkJdbcUrl      SINK_JDBC_URL: the downstream database the M6+ services write to (optional)
 * @param sinkUser         SINK_USER
 * @param sinkPassword     SINK_PASSWORD (demo-only; passed by name from .env, never on a command line)
 */
public record AppConfig(String bootstrapServers, Path outDir,
                        String sinkJdbcUrl, String sinkUser, String sinkPassword) {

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

        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", problems));
        }
        return new AppConfig(bootstrap, out, url, env.get("SINK_USER"), env.get("SINK_PASSWORD"));
    }

    /** Commands that write to the sink call this first: fail fast with a clear message. */
    public AppConfig requireSink() {
        if (sinkJdbcUrl == null || sinkUser == null || sinkPassword == null) {
            throw new IllegalArgumentException("SINK_JDBC_URL, SINK_USER and SINK_PASSWORD must be set "
                    + "(scripts/app.sh sets them from .env)");
        }
        return this;
    }
}

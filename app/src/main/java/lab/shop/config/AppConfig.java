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
 * @param bootstrapServers KAFKA_BOOTSTRAP_SERVERS: kafka:29092 inside Docker (INTERNAL listener),
 *                         localhost:9092 if you ever run the jar on your Mac (EXTERNAL listener)
 * @param outDir           OUT_DIR: where consumers write their "processed" log (mounted from ./out)
 */
public record AppConfig(String bootstrapServers, Path outDir) {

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

        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", problems));
        }
        return new AppConfig(bootstrap, out);
    }
}

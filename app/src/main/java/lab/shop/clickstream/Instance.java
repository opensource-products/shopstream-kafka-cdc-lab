package lab.shop.clickstream;

import java.net.InetAddress;

/**
 * A short, readable name for this process. In Docker every app container runs Java as PID 7, so the
 * PID can't tell instances apart; the container hostname (its short id) can. Override with INSTANCE.
 */
public final class Instance {

    private static final String NAME = resolve();

    public static String name() {
        return NAME;
    }

    private static String resolve() {
        String env = System.getenv("INSTANCE");
        if (env != null && !env.isBlank()) {
            return env;
        }
        try {
            String h = InetAddress.getLocalHost().getHostName();   // the container's short id in Docker
            return h.length() > 6 ? h.substring(0, 6) : h;          // 6 chars is plenty to tell instances apart
        } catch (Exception e) {
            return "pid" + ProcessHandle.current().pid();
        }
    }

    private Instance() {
    }
}

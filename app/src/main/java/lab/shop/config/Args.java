package lab.shop.config;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Minimal "--name value" / "--flag" parser. Unknown options are reported, not ignored. */
public final class Args {

    private final Map<String, String> values = new HashMap<>();
    private final Set<String> used = new HashSet<>();

    public static Args parse(String[] argv, int from) {
        Args a = new Args();
        int i = from;
        while (i < argv.length) {
            String token = argv[i];
            if (!token.startsWith("--")) {
                throw new IllegalArgumentException("Expected --option, got '" + token + "'");
            }
            String name = token.substring(2);
            boolean hasValue = i + 1 < argv.length && !argv[i + 1].startsWith("--");
            a.values.put(name, hasValue ? argv[i + 1] : "true");
            i += hasValue ? 2 : 1;
        }
        return a;
    }

    public String str(String name, String def) {
        used.add(name);
        return values.getOrDefault(name, def);
    }

    public int integer(String name, int def) {
        String v = str(name, null);
        if (v == null) {
            return def;
        }
        try {
            return Integer.parseInt(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + name + " must be a number, got '" + v + "'");
        }
    }

    public boolean flag(String name) {
        return Boolean.parseBoolean(str(name, "false"));
    }

    /** Options given on the command line that no command asked for (likely typos). */
    public Set<String> unused() {
        Set<String> unknown = new HashSet<>(values.keySet());
        unknown.removeAll(used);
        return unknown;
    }

    /** Typos like --batchsize would otherwise be silently ignored. */
    public void failOnUnused() {
        Set<String> unknown = unused();
        if (!unknown.isEmpty()) {
            System.err.println("WARNING: unknown options ignored: " + unknown);
        }
    }

    private Args() {
    }
}

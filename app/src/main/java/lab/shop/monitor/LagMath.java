package lab.shop.monitor;

import java.util.List;
import java.util.Locale;

/**
 * Pure functions behind the lag exporter (unit- and mutation-tested).
 *
 * Lag in MESSAGES = end offset - committed offset. Easy, but it hides how bad things are: 1,000 messages
 * behind is nothing on a busy topic and hours on a quiet one.
 * Lag in SECONDS = age of the OLDEST record the group hasn't processed yet (the record at its committed
 * offset). That is what matters: compare it with your SLA, and with the topic's retention (M8 exp. 5).
 */
public final class LagMath {

    /** One row of a metric: label values in the same order as the metric's label names. */
    public record Sample(List<String> labels, double value) {
    }

    public static long lagMessages(long committed, long end) {
        return Math.max(end - committed, 0);
    }

    /**
     * @param oldestUnreadTimestampMs timestamp of the record at the committed offset, or -1 if unknown
     *                                (e.g. retention already deleted it)
     */
    public static double lagSeconds(long committed, long end, long oldestUnreadTimestampMs, long nowMs) {
        if (lagMessages(committed, end) == 0 || oldestUnreadTimestampMs < 0) {
            return 0;
        }
        return Math.max(nowMs - oldestUnreadTimestampMs, 0) / 1000.0;
    }

    /** Prometheus text exposition format for one gauge. */
    public static String gauge(String name, String help, List<String> labelNames, List<Sample> samples) {
        StringBuilder sb = new StringBuilder()
                .append("# HELP ").append(name).append(' ').append(help).append('\n')
                .append("# TYPE ").append(name).append(" gauge\n");
        for (Sample s : samples) {
            sb.append(name);
            if (!labelNames.isEmpty()) {
                sb.append('{');
                for (int i = 0; i < labelNames.size(); i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    sb.append(labelNames.get(i)).append("=\"").append(escape(s.labels().get(i))).append('"');
                }
                sb.append('}');
            }
            sb.append(' ').append(format(s.value())).append('\n');
        }
        return sb.toString();
    }

    static String escape(String v) {
        return v.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    static String format(double v) {
        return v == Math.rint(v) && Math.abs(v) < 1e15 ? String.valueOf((long) v) : String.format(Locale.ROOT, "%.3f", v);
    }

    private LagMath() {
    }
}

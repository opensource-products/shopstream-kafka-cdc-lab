package lab.shop.cdc;

import java.util.regex.Pattern;
import lab.shop.Command;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.kafka.PollLoop;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Prints every record of every shop.cdc.shop.* topic as the parser sees it. A read-only viewer:
 * a throwaway group, from the beginning, never commits. Shows the parser coping with every table.
 */
public final class CdcPrinter implements Command, PollLoop.Handler {

    private static final Logger log = LoggerFactory.getLogger(CdcPrinter.class);
    private final AppConfig config;
    private final int idleExitMs;
    private final DebeziumEnvelopeParser parser = new DebeziumEnvelopeParser();
    private long changes;
    private long tombstones;
    private long invalid;

    public CdcPrinter(AppConfig config, Args args) {
        this.config = config;
        this.idleExitMs = args.integer("idle-exit-ms", 3000);
    }

    @Override
    public int run() {
        String group = "cdc-print-" + ProcessHandle.current().pid() + "-" + System.currentTimeMillis();
        return PollLoop.viewer(config, group, Pattern.compile("shop\\.cdc\\.shop\\..*"), idleExitMs).run(this);
    }

    @Override
    public void handle(ConsumerRecord<String, String> rec) {
        String where = String.format("%-12s p%d@%-3d", rec.topic().replace("shop.cdc.shop.", ""), rec.partition(), rec.offset());
        switch (parser.parse(rec.key(), rec.value())) {
            case ParseResult.Change c -> {
                changes++;
                ChangeEvent e = c.event();
                log.info("{} {} key={} lag={}ms id={}", where, e.op(), e.key(), e.captureLagMs(), e.eventId());
            }
            case ParseResult.Tombstone t -> {
                tombstones++;
                log.info("{} TOMBSTONE key={}", where, t.key());
            }
            case ParseResult.Invalid i -> {
                invalid++;
                log.warn("{} INVALID {}", where, i.reason());
            }
        }
    }

    @Override
    public String stats() {
        return "changes=" + changes + " tombstones=" + tombstones + " invalid=" + invalid;
    }
}

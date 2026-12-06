package lab.shop;

import lab.shop.avro.AvroPrinter;
import lab.shop.batch.BatchWaiter;
import lab.shop.batch.SalesReport;
import lab.shop.cdc.CdcPrinter;
import lab.shop.clickstream.ClickstreamConsumer;
import lab.shop.clickstream.ClickstreamProducer;
import lab.shop.clickstream.ProcessedLogCheck;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;
import lab.shop.kafka.DlqList;
import lab.shop.monitor.LagExporter;
import lab.shop.notify.NotificationSender;
import lab.shop.notify.NotificationService;
import lab.shop.outbox.OrderService;
import lab.shop.outbox.OutboxCheck;
import lab.shop.projector.OrderProjector;

/**
 * One entry point, one subcommand per lab exercise:
 *
 *   produce-clicks   write clickstream events (non-CDC, app-produced) to Kafka
 *   consume-clicks   read them with a consumer group, auto or manual commits
 *   check-clicks     compare what a group processed against what is in the topic
 *
 * Later milestones add CDC consumers, the projector, notifications and the report.
 */
public final class Main {

    public static void main(String[] argv) throws Exception {
        // Must be set before the first logger is created: logback.xml prints it on every line.
        System.setProperty("INSTANCE_NAME", lab.shop.clickstream.Instance.name());
        if (argv.length == 0 || argv[0].equals("help") || argv[0].equals("--help")) {
            usage();
            return;
        }
        String command = argv[0];
        Args args = Args.parse(argv, 1);

        // Fail fast: bad configuration exits with code 2 before any Kafka client exists.
        AppConfig config;
        try {
            config = AppConfig.fromEnv(System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("CONFIG ERROR: " + e.getMessage());
            System.exit(2);
            return;
        }

        // Constructors read all their options, so typos are reported before anything runs.
        Command cmd = switch (command) {
            case "produce-clicks" -> new ClickstreamProducer(config, args);
            case "consume-clicks" -> new ClickstreamConsumer(config, args);
            case "check-clicks" -> new ProcessedLogCheck(config, args);
            case "cdc-print" -> new CdcPrinter(config, args);
            case "project" -> new OrderProjector(config, args);
            case "notify" -> new NotificationService(config, args);
            case "send" -> new NotificationSender(config, args);
            case "wait-batch" -> new BatchWaiter(config, args);
            case "report" -> new SalesReport(config, args);
            case "dlq-list" -> new DlqList(config, args);
            case "avro-print" -> new AvroPrinter(config, args);
            case "place-order" -> new OrderService(config, args, "place");
            case "ship-order" -> new OrderService(config, args, "ship");
            case "events-print" -> new OutboxCheck(config, args, true);
            case "outbox-check" -> new OutboxCheck(config, args, false);
            case "lag-exporter" -> new LagExporter(config, args);
            default -> null;
        };
        if (cmd == null) {
            System.err.println("Unknown command: " + command);
            usage();
            System.exit(2);
            return;
        }
        args.failOnUnused();
        System.exit(cmd.run());
    }

    private static void usage() {
        System.out.println("""
            usage: <command> [--option value ...]

              produce-clicks  [--count 20] [--customers 5] [--no-key] [--delay-ms 0] [--acks all|1|0] [--topic shop.app.clickstream]
              consume-clicks  [--group clickstream-reader] [--commit manual|auto] [--batch-size 10]
                              [--delay-ms 0] [--max-poll 50] [--auto-commit-ms 1000] [--from earliest|latest]
                              [--idle-exit-ms 0] [--crash-after-received N] [--crash-before-commit N]
                              [--group-protocol classic|consumer] [--max-poll-interval-ms 60000]
              check-clicks    [--group clickstream-reader]

              cdc-print       [--idle-exit-ms 3000]                  parse every shop.cdc.shop.* record (read-only)
              project         [--group projector] [--idle-exit-ms 0]  orders+customers CDC -> sink read model
              notify          [--group notifier] [--max-age-min 60]   orders CDC -> shop.app.notifications
              send            --channel email|sms [--group <channel>-sender] [--contact-wait-sec 5]

              wait-batch      --batch-id X [--timeout-sec 120]   source COMPLETED + all invoices processed -> handoff
              report          --batch-id X                       one-shot report; refuses without the handoff

              avro-print      [--topic shop.avro.shop.orders] [--compare shop.cdc.shop.orders] [--reader-version N]
              place-order     [--customer 3] [--amount 42.00] [--mode outbox|dual-write] [--crash before-commit|after-db-commit]
              ship-order      --order N [--crash before-commit]       M14: state change + outbox event, one transaction
              events-print                                            every event on shop.events.order with headers
              outbox-check                                            do MySQL orders and Kafka events agree?
              lag-exporter    [--port 9308] [--interval-sec 10] [--groups regex]   Prometheus metrics: lag in messages AND seconds
              dlq-list        [--group g]                        dead letters in shop.dlq: source and reason
              project/notify/send ... --replay-dlq [--skip-poison]  re-run this group's dead letters through the handler
              project ... [--retry-budget-sec 60] [--reject-status S]   (S simulates a bug, for M9)

              --idle-exit-ms N  exit after N ms without records (one-shot mode); 0 = run until Ctrl-C
              --from earliest|latest  where a NEW group starts
            """);
    }

    private Main() {
    }
}

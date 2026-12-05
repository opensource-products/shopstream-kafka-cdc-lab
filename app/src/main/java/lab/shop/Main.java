package lab.shop;

import lab.shop.clickstream.ClickstreamConsumer;
import lab.shop.clickstream.ClickstreamProducer;
import lab.shop.clickstream.ProcessedLogCheck;
import lab.shop.config.AppConfig;
import lab.shop.config.Args;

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

              produce-clicks  [--count 20] [--customers 5] [--no-key] [--delay-ms 0] [--topic shop.app.clickstream]
              consume-clicks  [--group clickstream-reader] [--commit manual|auto] [--batch-size 10]
                              [--delay-ms 0] [--max-poll 50] [--auto-commit-ms 1000] [--from earliest|latest]
                              [--idle-exit-ms 0] [--crash-after-received N] [--crash-before-commit N]
              check-clicks    [--group clickstream-reader]
            """);
    }

    private Main() {
    }
}

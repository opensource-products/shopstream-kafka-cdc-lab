package lab.shop;

/** A subcommand. Returns the process exit code. */
public interface Command {
    int run() throws Exception;
}

package lab.shop.batch;

/**
 * The HANDOFF event on shop.app.batch-completed (key = batchId, compacted topic).
 *
 * Published by wait-batch only after BOTH were true:
 *   1. the source job said it finished (batch_runs.status = COMPLETED, streamed by Debezium), and
 *   2. our pipeline processed everything it produced (invoice_ledger has expectedCount rows for the batch).
 * Downstream jobs (the report) start from this event, never from "the topic looks quiet".
 */
public record BatchCompleted(
        String batchId,
        String job,
        int expectedCount,
        int processedCount,
        String sourceCompletedAt,
        String verifiedAt) {

    public static final String TOPIC = "shop.app.batch-completed";
}

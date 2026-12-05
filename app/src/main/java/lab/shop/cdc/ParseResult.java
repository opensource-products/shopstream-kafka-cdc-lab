package lab.shop.cdc;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Every Kafka record from a CDC topic is exactly one of these. A sealed type plus a switch means
 * the compiler makes every consumer decide what to do with each case; nothing is forgotten.
 */
public sealed interface ParseResult {

    /** A row change (c, r, u, d). */
    record Change(ChangeEvent event) implements ParseResult {
    }

    /** The null-value record Debezium writes after a delete, so compaction can drop the key. */
    record Tombstone(JsonNode key) implements ParseResult {
    }

    /**
     * Not a usable change: not JSON, missing fields, unknown op, TRUNCATE... Never thrown as an
     * exception, so one bad record can't kill the consumer. (M9 sends these to a dead-letter topic.)
     */
    record Invalid(String reason) implements ParseResult {
    }
}

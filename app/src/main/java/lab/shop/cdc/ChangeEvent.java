package lab.shop.cdc;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * One parsed Debezium row change. "before"/"after" are the row images (null where Debezium says null).
 *
 * @param table    source table, e.g. "orders"
 * @param key      primary key columns, e.g. {"id":1005}
 * @param source   where in MySQL this change came from
 * @param tsMs     when Debezium processed the change (top-level ts_ms)
 * @param eventId  stable, unique id derived from the source position: the same MySQL change always gets
 *                 the same id, even when Debezium or Kafka re-deliver it. Used for idempotency.
 */
public record ChangeEvent(
        String table,
        Op op,
        JsonNode key,
        JsonNode before,
        JsonNode after,
        SourceInfo source,
        long tsMs,
        String eventId) {

    /** The row as it is now: "after" for c/r/u, "before" for d. */
    public JsonNode currentOrLastRow() {
        return after != null ? after : before;
    }

    public boolean isSnapshot() {
        return op == Op.READ;
    }

    /**
     * A sortable position of this change in MySQL's binlog, e.g. "mysql-bin.000007:000000013138:000000".
     * A larger value = a LATER change. Used to ignore stale events (M9): when a dead letter is replayed,
     * newer changes to the same row may already be applied, and the old one must not overwrite them.
     * (Fixed-width numbers make plain string comparison correct, across binlog file rotations too.)
     */
    public String sourceVersion() {
        return String.format("%s:%012d:%06d", source.file(), source.pos(), source.row());
    }

    /** ms between the change in MySQL and Debezium processing it (MySQL's source ts has 1 s precision). */
    public long captureLagMs() {
        return source.tsMs() > 0 ? tsMs - source.tsMs() : -1;
    }

    /**
     * Where a change happened in MySQL, from the envelope's "source" block.
     *
     * @param snapshot "false" when streamed; "true"/"first"/"last"/... during a snapshot
     */
    public record SourceInfo(
            String name, String db, String table, String snapshot,
            String file, long pos, int row, String gtid, long tsMs) {
    }
}

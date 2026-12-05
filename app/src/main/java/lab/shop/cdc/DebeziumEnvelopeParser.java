package lab.shop.cdc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Optional;

/**
 * Turns raw Debezium JSON (key string + value string) into a {@link ParseResult}. Never throws.
 *
 * Robust to the variations you meet in practice, not just one sample payload:
 *   - JsonConverter with schemas.enable=true  -> {"schema":{...},"payload":{...}}   (our setup)
 *   - JsonConverter with schemas.enable=false -> the payload itself
 *   - null value, or {"schema":..,"payload":null}  -> tombstone
 *   - snapshot reads (op=r), creates, updates, deletes; JSON null vs. missing before/after
 *   - extra/unknown fields (new columns, new source fields) are ignored -> additive schema changes are safe
 *   - anything structurally wrong -> Invalid(reason), never an exception
 */
public final class DebeziumEnvelopeParser {

    private static final ObjectMapper JSON = new ObjectMapper();

    public ParseResult parse(String keyJson, String valueJson) {
        JsonNode key;
        try {
            key = keyJson == null ? null : unwrap(JSON.readTree(keyJson));
        } catch (JsonProcessingException e) {
            return new ParseResult.Invalid("key is not JSON");
        }

        if (valueJson == null) {
            return new ParseResult.Tombstone(key);
        }
        JsonNode env;
        try {
            env = unwrap(JSON.readTree(valueJson));
        } catch (JsonProcessingException e) {
            return new ParseResult.Invalid("value is not JSON");
        }
        if (env == null || env.isNull()) {
            return new ParseResult.Tombstone(key);   // {"schema":...,"payload":null}
        }
        if (!env.isObject()) {
            return new ParseResult.Invalid("value is not a JSON object");
        }

        String opCode = text(env, "op");
        if (opCode == null) {
            return new ParseResult.Invalid("missing 'op' (not a Debezium change event?)");
        }
        Optional<Op> op = Op.fromCode(opCode);
        if (op.isEmpty()) {
            return new ParseResult.Invalid("unknown op '" + opCode + "'");
        }
        if (op.get() == Op.TRUNCATE || op.get() == Op.MESSAGE) {
            return new ParseResult.Invalid("op '" + opCode + "' carries no row data; not supported here");
        }

        JsonNode before = nullIfJsonNull(env.get("before"));
        JsonNode after = nullIfJsonNull(env.get("after"));
        switch (op.get()) {
            case CREATE, READ, UPDATE -> {
                if (after == null || !after.isObject()) {
                    return new ParseResult.Invalid("op '" + opCode + "' without an 'after' row");
                }
            }
            case DELETE -> {
                if (before == null || !before.isObject()) {
                    return new ParseResult.Invalid("delete without a 'before' row");
                }
            }
            default -> {
                // TRUNCATE and MESSAGE were rejected above
            }
        }

        JsonNode src = env.get("source");
        if (src == null || !src.isObject()) {
            return new ParseResult.Invalid("missing 'source' block");
        }
        ChangeEvent.SourceInfo source = new ChangeEvent.SourceInfo(
                text(src, "name"), text(src, "db"), text(src, "table"),
                Optional.ofNullable(text(src, "snapshot")).orElse("false"),
                text(src, "file"), src.path("pos").asLong(-1), src.path("row").asInt(0),
                text(src, "gtid"), src.path("ts_ms").asLong(0));
        if (source.table() == null || source.file() == null || source.pos() < 0) {
            return new ParseResult.Invalid("source block lacks table/file/pos");
        }

        return new ParseResult.Change(new ChangeEvent(
                source.table(), op.get(), key, before, after, source,
                env.path("ts_ms").asLong(0), eventId(op.get(), source, key)));
    }

    /**
     * A stable id for "this change in MySQL":
     *   streamed: binlog file + position of the rows event + row index inside it. Unique per row change,
     *             and identical when Debezium re-sends the same change after a restart.
     *   snapshot: every snapshot row shares ONE binlog position, so add table + primary key.
     *             A later re-snapshot happens at a new position, so its rows get new ids (and are re-applied).
     */
    static String eventId(Op op, ChangeEvent.SourceInfo s, JsonNode key) {
        String base = s.name() + "/" + s.file() + ":" + s.pos();
        return op == Op.READ
                ? base + "/snapshot/" + s.table() + "/" + (key == null ? "?" : key.toString())
                : base + ":" + s.row();
    }

    /** {"schema":..,"payload":X} -> X ; anything else unchanged. */
    private static JsonNode unwrap(JsonNode n) {
        if (n != null && n.isObject() && n.has("payload") && n.has("schema")) {
            return n.get("payload");
        }
        return n;
    }

    private static JsonNode nullIfJsonNull(JsonNode n) {
        return n == null || n.isNull() ? null : n;
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }
}

package lab.shop.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Shapes taken from real events captured in M5, plus the edge cases a consumer must survive. */
class DebeziumEnvelopeParserTest {

    private final DebeziumEnvelopeParser parser = new DebeziumEnvelopeParser();

    private static final String KEY_WRAPPED =
            "{\"schema\":{\"type\":\"struct\",\"fields\":[{\"type\":\"int64\",\"field\":\"id\"}]},\"payload\":{\"id\":1005}}";

    private static String source(String snapshot, String gtid, long pos, int row) {
        return "{\"version\":\"3.6.4.Final\",\"connector\":\"mysql\",\"name\":\"shop.cdc\",\"ts_ms\":1796471453000,"
                + "\"snapshot\":\"" + snapshot + "\",\"db\":\"shop\",\"table\":\"orders\",\"server_id\":1,"
                + "\"gtid\":" + (gtid == null ? "null" : "\"" + gtid + "\"") + ","
                + "\"file\":\"mysql-bin.000007\",\"pos\":" + pos + ",\"row\":" + row + "}";
    }

    private static String order(String status) {
        return "{\"id\":1005,\"customer_id\":6,\"status\":\"" + status + "\",\"total_amount\":\"338.99\",\"currency\":\"USD\"}";
    }

    private static String wrapped(String payload) {
        return "{\"schema\":{\"type\":\"struct\",\"name\":\"shop.cdc.shop.orders.Envelope\"},\"payload\":" + payload + "}";
    }

    @Test
    void schemaWrappedCreate() {
        String v = wrapped("{\"before\":null,\"after\":" + order("PLACED") + ",\"op\":\"c\",\"source\":"
                + source("false", "uuid:34", 620, 0) + ",\"ts_ms\":1796471453881,\"transaction\":null}");
        ChangeEvent e = assertInstanceOf(ParseResult.Change.class, parser.parse(KEY_WRAPPED, v)).event();
        assertEquals(Op.CREATE, e.op());
        assertEquals("orders", e.table());
        assertEquals(1005, e.key().get("id").asLong());
        assertNull(e.before());
        assertEquals("PLACED", e.after().get("status").asText());
        assertEquals("shop.cdc/mysql-bin.000007:620:0", e.eventId());
        assertEquals(881, e.captureLagMs());
    }

    @Test
    void plainUpdateWithoutSchemaWrapper() {
        String v = "{\"before\":" + order("PLACED") + ",\"after\":" + order("PAID") + ",\"op\":\"u\",\"source\":"
                + source("false", "uuid:35", 1132, 0) + ",\"ts_ms\":1}";
        ChangeEvent e = assertInstanceOf(ParseResult.Change.class, parser.parse("{\"id\":1005}", v)).event();
        assertEquals(Op.UPDATE, e.op());
        assertEquals("PLACED", e.before().get("status").asText());
        assertEquals("PAID", e.after().get("status").asText());
    }

    @Test
    void deleteUsesBeforeImage() {
        String v = wrapped("{\"before\":" + order("SHIPPED") + ",\"after\":null,\"op\":\"d\",\"source\":"
                + source("false", "uuid:39", 2646, 0) + ",\"ts_ms\":1}");
        ChangeEvent e = assertInstanceOf(ParseResult.Change.class, parser.parse(KEY_WRAPPED, v)).event();
        assertEquals(Op.DELETE, e.op());
        assertNull(e.after());
        assertEquals("SHIPPED", e.currentOrLastRow().get("status").asText());
    }

    @Test
    void nullValueIsTombstone() {
        ParseResult r = parser.parse(KEY_WRAPPED, null);
        assertEquals(1005, assertInstanceOf(ParseResult.Tombstone.class, r).key().get("id").asLong());
    }

    @Test
    void wrappedNullPayloadIsTombstone() {
        assertInstanceOf(ParseResult.Tombstone.class, parser.parse(KEY_WRAPPED, "{\"schema\":null,\"payload\":null}"));
    }

    @Test
    void snapshotReadsGetDistinctIdsDespiteSharedPosition() {
        String v1 = wrapped("{\"before\":null,\"after\":" + order("PAID") + ",\"op\":\"r\",\"source\":"
                + source("first", null, 198, 0) + ",\"ts_ms\":1}");
        String v2 = v1.replace("1005", "1006");
        ChangeEvent a = ((ParseResult.Change) parser.parse("{\"id\":1005}", v1)).event();
        ChangeEvent b = ((ParseResult.Change) parser.parse("{\"id\":1006}", v2)).event();
        assertTrue(a.isSnapshot());
        assertEquals(a.source().pos(), b.source().pos());
        assertNotEquals(a.eventId(), b.eventId());
    }

    @Test
    void sameChangeRedeliveredGetsSameId() {
        String v = "{\"after\":" + order("PAID") + ",\"op\":\"u\",\"source\":" + source("false", "g", 1132, 0) + "}";
        assertEquals(((ParseResult.Change) parser.parse("{\"id\":1005}", v)).event().eventId(),
                ((ParseResult.Change) parser.parse("{\"id\":1005}", v)).event().eventId());
    }

    @Test
    void unknownFieldsAndNewColumnsAreIgnored() {
        String row = order("PAID").replace("}", ",\"color\":\"black\"}");
        String v = "{\"after\":" + row + ",\"op\":\"u\",\"source\":" + source("false", "g", 5, 0)
                + ",\"ts_ms\":1,\"some_future_field\":{\"x\":1}}";
        assertInstanceOf(ParseResult.Change.class, parser.parse("{\"id\":1005}", v));
    }

    @Test
    void sourceVersionOrdersChangesAcrossPositionsAndFiles() {
        ChangeEvent early = ((ParseResult.Change) parser.parse("{\"id\":1005}", "{\"after\":" + order("PLACED")
                + ",\"op\":\"c\",\"source\":" + source("false", "g", 620, 0) + "}")).event();
        ChangeEvent later = ((ParseResult.Change) parser.parse("{\"id\":1005}", "{\"after\":" + order("PAID")
                + ",\"op\":\"u\",\"source\":" + source("false", "g", 15190, 0) + "}")).event();
        ChangeEvent nextRow = ((ParseResult.Change) parser.parse("{\"id\":1005}", "{\"after\":" + order("PAID")
                + ",\"op\":\"u\",\"source\":" + source("false", "g", 15190, 1) + "}")).event();
        ChangeEvent nextFile = ((ParseResult.Change) parser.parse("{\"id\":1005}", "{\"after\":" + order("PAID")
                + ",\"op\":\"u\",\"source\":" + source("false", "g", 4, 0).replace("000007", "000008") + "}")).event();
        assertEquals("mysql-bin.000007:000000000620:000000", early.sourceVersion());
        assertTrue(early.sourceVersion().compareTo(later.sourceVersion()) < 0, "numeric, not text, order of positions");
        assertTrue(later.sourceVersion().compareTo(nextRow.sourceVersion()) < 0);
        assertTrue(nextRow.sourceVersion().compareTo(nextFile.sourceVersion()) < 0, "a later binlog file wins");
    }

    @Test
    void positionZeroIsValidButMissingTableIsNot() {
        String ok = "{\"after\":" + order("PAID") + ",\"op\":\"c\",\"source\":" + source("false", "g", 0, 0) + "}";
        assertInstanceOf(ParseResult.Change.class, parser.parse("{\"id\":1005}", ok));
        String noTable = ok.replace("\"table\":\"orders\",", "");
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("{\"id\":1005}", noTable));
        String noFile = ok.replace("\"file\":\"mysql-bin.000007\",", "");
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("{\"id\":1005}", noFile));
    }

    @Test
    void streamedEventIsNotSnapshotAndLagNeedsSourceTime() {
        String v = "{\"after\":" + order("PAID") + ",\"op\":\"c\",\"source\":"
                + source("false", "g", 5, 0).replace("\"ts_ms\":1796471453000", "\"ts_ms\":0") + ",\"ts_ms\":100}";
        ChangeEvent e = ((ParseResult.Change) parser.parse("{\"id\":1005}", v)).event();
        assertEquals(false, e.isSnapshot());
        assertEquals(-1, e.captureLagMs(), "no source timestamp -> lag unknown");
        assertEquals("c", e.op().code());
        assertEquals(Op.UPDATE, Op.fromCode("u").orElseThrow());
        assertTrue(Op.fromCode("z").isEmpty());
    }

    @Test
    void malformedInputsAreInvalidNotExceptions() {
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("{\"id\":1}", "this is not json"));
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("not-json", "{}"));
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("{\"id\":1}", "[1,2,3]"));
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("{\"id\":1}", "{\"customerId\":1,\"seq\":3}"));
        assertInstanceOf(ParseResult.Invalid.class,
                parser.parse("{\"id\":1}", "{\"op\":\"x\",\"after\":{},\"source\":" + source("false", "g", 1, 0) + "}"));
        assertInstanceOf(ParseResult.Invalid.class,
                parser.parse("{\"id\":1}", "{\"op\":\"c\",\"after\":null,\"source\":" + source("false", "g", 1, 0) + "}"));
        assertInstanceOf(ParseResult.Invalid.class,
                parser.parse("{\"id\":1}", "{\"op\":\"d\",\"before\":null,\"source\":" + source("false", "g", 1, 0) + "}"));
        assertInstanceOf(ParseResult.Invalid.class, parser.parse("{\"id\":1}", "{\"op\":\"c\",\"after\":{\"id\":1}}"));
        assertInstanceOf(ParseResult.Invalid.class,
                parser.parse(null, "{\"op\":\"t\",\"source\":" + source("false", "g", 1, 0) + "}"));
    }
}

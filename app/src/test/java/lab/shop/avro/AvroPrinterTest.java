package lab.shop.avro;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/** The M12 lesson as a test: a rename that Avro calls "compatible" silently yields the default value. */
class AvroPrinterTest {

    private static Schema row(String amountField) {
        return SchemaBuilder.record("Value").namespace("shop.avro.shop.orders").fields()
                .requiredLong("id")
                .name(amountField).type().stringType().stringDefault("0.00")
                .endRecord();
    }

    private static Schema envelope(Schema row) {
        return SchemaBuilder.record("Envelope").namespace("shop.avro.shop.orders").fields()
                .name("before").type().optional().type(row)
                .name("after").type().optional().type(row)
                .requiredString("op")
                .endRecord();
    }

    private static ConsumerRecord<Object, Object> record(Schema env, GenericRecord after, String op) {
        GenericRecord e = new GenericData.Record(env);
        e.put("before", null);
        e.put("after", after);
        e.put("op", op);
        return new ConsumerRecord<>("shop.avro.shop.orders", 0, 3L, "{\"id\":1001}", e);
    }

    @Test
    void renamedFieldIsReadAsTheDefaultByAnOldConsumer() {
        Schema v3 = row("amount");             // after: RENAME COLUMN total_amount TO amount
        GenericRecord after = new GenericData.Record(v3);
        after.put("id", 1001L);
        after.put("amount", "119.49");
        String asOld = AvroPrinter.describeAs(record(envelope(v3), after, "u"), row("total_amount"));
        assertTrue(asOld.contains("\"total_amount\": \"0.00\""), asOld);   // NOT 119.49: silent data loss
        assertTrue(asOld.contains("op=u"), asOld);
    }

    @Test
    void incompatibleReaderIsReportedNotThrown() {
        Schema writer = row("amount");
        GenericRecord after = new GenericData.Record(writer);
        after.put("id", 1L);
        after.put("amount", "1.00");
        Schema reader = SchemaBuilder.record("Value").namespace("shop.avro.shop.orders").fields()
                .requiredLong("id").requiredInt("qty").endRecord();     // required field, no default
        String out = AvroPrinter.describeAs(record(envelope(writer), after, "u"), reader);
        assertTrue(out.contains("CANNOT be read with the reader schema"), out);
    }

    @Test
    void describeHandlesTombstonesAndNonAvroValues() {
        assertTrue(AvroPrinter.describe(new ConsumerRecord<>("t", 1, 7L, "k", null)).endsWith("TOMBSTONE"));
        assertTrue(AvroPrinter.describe(new ConsumerRecord<>("t", 1, 8L, "k", "text")).contains("not an Avro record: String"));
        Schema v1 = row("total_amount");
        GenericRecord after = new GenericData.Record(v1);
        after.put("id", 1L);
        after.put("total_amount", "9.99");
        String line = AvroPrinter.describe(record(envelope(v1), after, "c"));
        assertTrue(line.startsWith("p0@3  key={\"id\":1001}  op=c"), line);
        assertTrue(line.endsWith("row-schema-fields=[id, total_amount]"), line);
        // a tombstone-like record without an "after" row falls back to the plain description
        assertEquals(AvroPrinter.describe(new ConsumerRecord<>("t", 0, 1L, "k", null)),
                AvroPrinter.describeAs(new ConsumerRecord<>("t", 0, 1L, "k", null), v1));
    }

    @Test
    void rowSchemaUnwrapsTheNullableUnion() {
        Schema v1 = row("total_amount");
        assertEquals(v1, AvroPrinter.rowSchema(envelope(v1)));
        Schema plain = SchemaBuilder.record("E").fields().name("after").type(v1).noDefault().endRecord();
        assertEquals(v1, AvroPrinter.rowSchema(plain));
        assertNull(AvroPrinter.rowSchema(SchemaBuilder.record("X").fields().requiredString("op").endRecord()));
        Schema notRecord = SchemaBuilder.record("Y").fields().requiredString("after").endRecord();
        assertNull(AvroPrinter.rowSchema(notRecord));
    }
}

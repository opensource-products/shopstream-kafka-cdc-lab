package lab.shop.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

class DeadLettersTest {

    @Test
    void headersAreReplacedNotDuplicated() {
        RecordHeaders hs = new RecordHeaders();
        DeadLetters.put(hs, DeadLetters.H_REASON, "first");
        DeadLetters.put(hs, DeadLetters.H_REASON, "second");
        assertEquals("second", DeadLetters.header(hs, DeadLetters.H_REASON));
        assertEquals(1, hs.toArray().length);
        assertNull(DeadLetters.header(hs, "absent"));
    }

    @Test
    void replayRebuildsTheOriginalRecord() {
        RecordHeaders hs = new RecordHeaders();
        DeadLetters.put(hs, DeadLetters.H_TOPIC, "shop.cdc.shop.orders");
        DeadLetters.put(hs, DeadLetters.H_PARTITION, "2");
        DeadLetters.put(hs, DeadLetters.H_OFFSET, "41");
        ConsumerRecord<String, String> dl = new ConsumerRecord<>(DeadLetters.TOPIC, 0, 7, 123L,
                TimestampType.CREATE_TIME, -1, -1, "{\"id\":1}", "value", hs, Optional.empty());
        ConsumerRecord<String, String> original = DlqReplayer.rebuild(dl);
        assertEquals("shop.cdc.shop.orders", original.topic());
        assertEquals(2, original.partition());
        assertEquals(41, original.offset());
        assertEquals("{\"id\":1}", original.key());
        assertEquals("value", original.value());
    }
}

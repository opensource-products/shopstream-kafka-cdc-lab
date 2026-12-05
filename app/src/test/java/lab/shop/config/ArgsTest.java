package lab.shop.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ArgsTest {

    @Test
    void optionsFlagsAndDefaults() {
        Args a = Args.parse(new String[] {"cmd", "--count", "30", "--no-key", "--group", "g1"}, 1);
        assertEquals(30, a.integer("count", 20));
        assertTrue(a.flag("no-key"));
        assertEquals("g1", a.str("group", "x"));
        assertEquals("earliest", a.str("from", "earliest"));
        assertFalse(a.flag("absent"));
        assertEquals(7, a.integer("absent-number", 7));
    }

    @Test
    void reportsUnusedOptions() {
        Args a = Args.parse(new String[] {"--count", "3", "--batchsize", "9"}, 0);
        a.integer("count", 1);
        assertEquals(java.util.Set.of("batchsize"), a.unused());
    }

    @Test
    void trailingFlagAndBadInput() {
        assertTrue(Args.parse(new String[] {"--a", "1", "--verbose"}, 0).flag("verbose"));
        assertThrows(IllegalArgumentException.class, () -> Args.parse(new String[] {"oops"}, 0));
        assertThrows(IllegalArgumentException.class,
                () -> Args.parse(new String[] {"--count", "many"}, 0).integer("count", 1));
    }
}

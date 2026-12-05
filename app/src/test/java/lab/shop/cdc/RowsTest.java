package lab.shop.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class RowsTest {

    private static JsonNode row(String json) throws Exception {
        return new ObjectMapper().readTree(json);
    }

    @Test
    void decimalAsStringOrNumber() throws Exception {
        assertEquals(new BigDecimal("338.99"), Rows.requireDecimal(row("{\"a\":\"338.99\"}"), "a"));
        assertEquals(0, new BigDecimal("338.99").compareTo(Rows.requireDecimal(row("{\"a\":338.99}"), "a")));
    }

    @Test
    void mysqlTinyintBooleans() throws Exception {
        assertTrue(Rows.optBool(row("{\"b\":1}"), "b", false));
        assertFalse(Rows.optBool(row("{\"b\":0}"), "b", true));
        assertTrue(Rows.optBool(row("{\"b\":true}"), "b", false));
        assertTrue(Rows.optBool(row("{}"), "b", true));
    }

    @Test
    void optionalNullAndRequiredMissing() throws Exception {
        assertNull(Rows.optText(row("{\"phone\":null}"), "phone"));
        assertThrows(Rows.MissingColumnException.class, () -> Rows.requireText(row("{\"x\":1}"), "status"));
        assertThrows(Rows.MissingColumnException.class, () -> Rows.requireLong(row("{\"id\":\"abc\"}"), "id"));
    }
}

package lab.shop.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;

/**
 * Typed, null-safe access to CDC row columns. Tolerant of the encodings a column can arrive in,
 * so a converter setting change doesn't silently corrupt data:
 *   DECIMAL  "338.99" (decimal.handling.mode=string) or 338.99 (=double)
 *   BOOLEAN  1 / 0 (MySQL TINYINT(1), Debezium default) or true / false (with a boolean converter)
 * A REQUIRED column that is missing throws {@link MissingColumnException}: that's a schema change the
 * consumer must not guess about (e.g. a renamed or dropped column).
 */
public final class Rows {

    public static long requireLong(JsonNode row, String col) {
        JsonNode v = require(row, col);
        if (v.isNumber()) {
            return v.asLong();
        }
        try {
            return Long.parseLong(v.asText());
        } catch (NumberFormatException e) {
            throw new MissingColumnException(col + " is not an integer: " + v);
        }
    }

    public static String requireText(JsonNode row, String col) {
        return require(row, col).asText();
    }

    public static BigDecimal requireDecimal(JsonNode row, String col) {
        JsonNode v = require(row, col);
        try {
            return v.isNumber() ? v.decimalValue() : new BigDecimal(v.asText());
        } catch (NumberFormatException e) {
            throw new MissingColumnException(col + " is not a decimal: " + v);
        }
    }

    /** Optional column: null if absent or SQL NULL. */
    public static String optText(JsonNode row, String col) {
        JsonNode v = row == null ? null : row.get(col);
        return v == null || v.isNull() ? null : v.asText();
    }

    public static boolean optBool(JsonNode row, String col, boolean def) {
        JsonNode v = row == null ? null : row.get(col);
        if (v == null || v.isNull()) {
            return def;
        }
        if (v.isBoolean()) {
            return v.asBoolean();
        }
        if (v.isNumber()) {
            return v.asInt() != 0;
        }
        return "true".equalsIgnoreCase(v.asText()) || "1".equals(v.asText());
    }

    private static JsonNode require(JsonNode row, String col) {
        JsonNode v = row == null ? null : row.get(col);
        if (v == null || v.isNull()) {
            throw new MissingColumnException("required column '" + col + "' missing or null");
        }
        return v;
    }

    /** A row doesn't have the shape this consumer was written for. */
    public static final class MissingColumnException extends RuntimeException {
        public MissingColumnException(String message) {
            super(message);
        }
    }

    private Rows() {
    }
}

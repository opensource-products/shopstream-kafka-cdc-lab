package lab.shop.cdc;

import java.util.Optional;

/** Debezium's "op" codes. */
public enum Op {
    CREATE("c"),     // INSERT, streamed from the binlog
    READ("r"),       // row read during a snapshot (it already existed)
    UPDATE("u"),
    DELETE("d"),
    TRUNCATE("t"),   // TRUNCATE TABLE: no row data at all
    MESSAGE("m");    // logical decoding message (not produced by MySQL)

    private final String code;

    Op(String code) {
        this.code = code;
    }

    public String code() {
        return code;
    }

    public static Optional<Op> fromCode(String code) {
        for (Op op : values()) {
            if (op.code.equals(code)) {
                return Optional.of(op);
            }
        }
        return Optional.empty();
    }
}

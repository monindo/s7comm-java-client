package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.S7ValueException;
import java.util.Objects;
import java.util.Optional;

/**
 * An entry of a list of names, for a screen on which a person chooses variables.
 *
 * @param name        the whole name, ready for {@link S7PlusClient#browse(String, int)} or a read
 * @param kind        what it is
 * @param typeText    the data type as STEP 7 writes it, or an empty text for a data block and an unknown type
 * @param symbol      the variable to read, or empty if the entry is none, or one that the library does not read
 * @param notWritable why a write cannot succeed, or empty for a variable that the client can write. The program and the
 *                    protection of the CPU can still refuse the write
 */
public record SymbolNode(String name, Kind kind, String typeText, Optional<Symbol> symbol,
        Optional<S7ValueException.Reason> notWritable) {

    /** What an entry is. */
    public enum Kind {
        /** A data block. It has entries. */
        DATA_BLOCK,
        /** A structure. It has entries. */
        STRUCTURE,
        /** An array of structures. Its entries are the structures. */
        STRUCTURE_ARRAY,
        /** A variable, or an array of values. */
        VARIABLE,
        /** A variable whose data type the library does not read. */
        NOT_SUPPORTED;

        /**
         * Tells whether the entry has entries itself.
         *
         * @return {@code true} if {@link S7PlusClient#browse(String, int)} takes its name
         */
        public boolean hasEntries() {
            return this == DATA_BLOCK || this == STRUCTURE || this == STRUCTURE_ARRAY;
        }
    }

    /**
     * Checks the fields.
     *
     * @throws NullPointerException if a field is {@code null}
     */
    public SymbolNode {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(typeText, "typeText");
        Objects.requireNonNull(symbol, "symbol");
        Objects.requireNonNull(notWritable, "notWritable");
    }
}

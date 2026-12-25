package com.monindo.protocol.s7comm.client.plus;

import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * One step of a list of names.
 *
 * @param nodes the entries, in the order of the program
 * @param next  where the next step starts, for {@link S7PlusClient#browse(String, int)}, or empty at the end
 */
public record BrowsePage(List<SymbolNode> nodes, OptionalInt next) {

    /**
     * Copies the list.
     *
     * @throws NullPointerException if a field is {@code null}
     */
    public BrowsePage {
        nodes = List.copyOf(nodes);
        Objects.requireNonNull(next, "next");
    }
}

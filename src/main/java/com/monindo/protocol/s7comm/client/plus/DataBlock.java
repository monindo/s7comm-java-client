package com.monindo.protocol.s7comm.client.plus;

import java.util.Objects;

/**
 * A data block of the program.
 *
 * @param number the number
 * @param name   the name in the project
 * @param loaded {@code false} if the block is in the load memory only: it has no values to read
 */
public record DataBlock(int number, String name, boolean loaded) {

    /**
     * Checks the fields.
     *
     * @throws NullPointerException if the name is {@code null}
     */
    public DataBlock {
        Objects.requireNonNull(name, "name");
    }
}

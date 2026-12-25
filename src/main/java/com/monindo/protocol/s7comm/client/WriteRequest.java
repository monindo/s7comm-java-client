package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Value;
import java.util.Objects;

/**
 * One value to write.
 *
 * @param address the address
 * @param value   the value; its type and its number of elements must be those of the address
 */
public record WriteRequest(S7Address address, S7Value value) {

    /**
     * Checks that nothing is missing.
     *
     * @throws NullPointerException if a parameter is {@code null}
     */
    public WriteRequest {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(value, "value");
    }

    /**
     * Makes a request from the text of an address.
     *
     * @param address the address, as {@link S7Address#parse(String)} reads it
     * @param value   the value
     * @return the request
     * @throws IllegalArgumentException if the text is not an address
     */
    public static WriteRequest of(String address, S7Value value) {
        return new WriteRequest(S7Address.parse(address), value);
    }
}

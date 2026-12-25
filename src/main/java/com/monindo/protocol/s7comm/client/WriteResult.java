package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Exception;
import java.util.Objects;
import java.util.Optional;

/**
 * The result of one address of a write: done, or the reason why not.
 *
 * @param address the address
 * @param failure why the CPU or the client refused the value, or empty after a success; {@link S7Exception#delivery()}
 *                tells if the write can have reached the CPU
 */
public record WriteResult(S7Address address, Optional<S7Exception> failure) {

    /**
     * Checks that nothing is missing.
     *
     * @throws NullPointerException if a parameter is {@code null}
     */
    public WriteResult {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(failure, "failure");
    }

    /**
     * Tells whether the CPU confirmed the write.
     *
     * @return {@code true} if there is no failure
     */
    public boolean isSuccess() {
        return failure.isEmpty();
    }
}

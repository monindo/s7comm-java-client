package com.monindo.protocol.s7comm.client.plus;

import java.time.Instant;
import java.util.Objects;

/**
 * The CPU has other variables than before: somebody loaded another program. The client finds the names again by itself.
 *
 * @param time           when the client saw it; the change came before
 * @param whileConnected {@code true} if it came during a connection, {@code false} if the client saw it after a new one
 */
public record ProgramChange(Instant time, boolean whileConnected) {

    /**
     * Checks the fields.
     *
     * @throws NullPointerException if the time is {@code null}
     */
    public ProgramChange {
        Objects.requireNonNull(time, "time");
    }
}

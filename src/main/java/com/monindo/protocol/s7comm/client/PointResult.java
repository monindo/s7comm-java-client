package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.client.plus.SymbolResult;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The result of one variable of a read, with an address or with a name. An application that uses {@link S7Client} and
 * {@link com.monindo.protocol.s7comm.client.plus.S7PlusClient S7PlusClient} can handle the results of both with the same
 * code.
 */
public sealed interface PointResult permits ReadResult, SymbolResult {

    /**
     * Returns what was read.
     *
     * @return the address or the name, as text
     */
    String point();

    /**
     * Tells whether there is a value.
     *
     * @return {@code true} if {@link #value()} returns a value
     */
    boolean isSuccess();

    /**
     * Returns the value.
     *
     * @return the value
     * @throws S7Exception if there is no value: the failure of {@link #failure()}
     */
    S7Value value();

    /**
     * Returns the reason why there is no value.
     *
     * @return the failure, or empty
     */
    Optional<S7Exception> failure();

    /**
     * Returns what the CPU sent for the variable. The two protocols send different forms: see the class of the result.
     *
     * @return the octets, or empty when the CPU sent none
     */
    Optional<S7Data> octets();

    /**
     * Returns when the client got the value, or knew the failure. It is the clock of the client.
     *
     * @return the time
     */
    Instant time();

    /**
     * Returns the message that held the value. Values with the same number come from one message of the CPU.
     *
     * @return the number; empty after a failure, and for a value that needed several messages
     */
    OptionalInt message();

    /**
     * Tells whether a request for this variable left the client.
     *
     * @return {@code false} if the CPU was not asked at all
     */
    boolean attempted();
}

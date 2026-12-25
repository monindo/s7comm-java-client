package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7Value;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/** The result of one address of a read: its value, or the reason why there is none. */
public final class ReadResult implements PointResult {

    private final S7Address address;
    private final S7Data octets;
    private final S7Value value;
    private final S7Exception failure;
    private final Instant time;
    private final int message;

    private ReadResult(S7Address address, S7Data octets, S7Value value, S7Exception failure, Instant time,
            int message) {
        this.address = Objects.requireNonNull(address, "address");
        this.octets = octets;
        this.value = value;
        this.failure = failure;
        this.time = time;
        this.message = message;
    }

    static ReadResult of(S7Address address, S7Data octets, S7Value value, Instant time, int message) {
        return new ReadResult(address, octets, Objects.requireNonNull(value, "value"), null, time, message);
    }

    static ReadResult failed(S7Address address, S7Data octets, S7Exception failure, Instant time) {
        return new ReadResult(address, octets, null, Objects.requireNonNull(failure, "failure"), time, 0);
    }

    /**
     * Returns the address that was read.
     *
     * @return the address
     */
    public S7Address address() {
        return address;
    }

    /**
     * Returns the address as text.
     *
     * @return the text of {@link #address()}
     */
    @Override
    public String point() {
        return address.toString();
    }

    /**
     * Tells whether there is a value.
     *
     * @return {@code true} if the CPU gave a valid value
     */
    @Override
    public boolean isSuccess() {
        return failure == null;
    }

    /**
     * Returns the value.
     *
     * @return the value
     * @throws com.monindo.protocol.s7comm.S7ItemException          if the CPU refused the address
     * @throws com.monindo.protocol.s7comm.MalformedMessageException if the octets are not a value of the type
     * @throws S7Exception                                           if the connection or the message failed
     */
    @Override
    public S7Value value() {
        if (failure != null) {
            throw failure;
        }
        return value;
    }

    /**
     * Returns the reason why there is no value.
     *
     * @return the exception that {@link #value()} throws, or empty after a success
     */
    @Override
    public Optional<S7Exception> failure() {
        return Optional.ofNullable(failure);
    }

    /**
     * Returns the octets that the CPU sent. They are there also when they are not a value of the type. A single
     * {@link com.monindo.protocol.s7comm.S7Type#BOOL BOOL} has one octet, 0 or 1.
     *
     * @return the octets, or empty when the CPU sent none
     */
    @Override
    public Optional<S7Data> octets() {
        return Optional.ofNullable(octets);
    }

    /**
     * Returns when the client got the last octet of the value, or knew the failure. It is the clock of the client, not that
     * of the CPU.
     *
     * @return the time
     */
    @Override
    public Instant time() {
        return time;
    }

    /**
     * Returns the message that held the value. Values with the same number come from one message of the CPU. The number has
     * no other meaning, and one client gives it again only after a very long time.
     *
     * @return the number; empty after a failure, and for a value that needed several messages: the program of the CPU can
     *         have changed it between two of them
     */
    @Override
    public OptionalInt message() {
        return message == 0 ? OptionalInt.empty() : OptionalInt.of(message);
    }

    /**
     * Tells whether a request for this address left the client. After a time-out or a lost connection, the client does not
     * send the other requests of the same call.
     *
     * @return {@code false} if the address was not asked at all
     */
    @Override
    public boolean attempted() {
        return failure == null || failure.delivery() != Delivery.NOT_SENT;
    }

    /**
     * Returns the address and whether there is a value. It does not show the value.
     *
     * @return the text
     */
    @Override
    public String toString() {
        return "ReadResult[" + address + ", " + (failure == null ? "success" : failure.getMessage()) + "]";
    }
}

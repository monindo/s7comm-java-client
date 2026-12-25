package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.client.PointResult;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/** The result of one variable of a read: its value, or the reason why there is none. */
public final class SymbolResult implements PointResult {

    private final String name;
    private final S7Data octets;
    private final S7Value value;
    private final S7Exception failure;
    private final Instant time;
    private final int message;
    private final boolean checked;

    private SymbolResult(String name, S7Data octets, S7Value value, S7Exception failure, Instant time, int message,
            boolean checked) {
        this.name = Objects.requireNonNull(name, "name");
        this.octets = octets;
        this.value = value;
        this.failure = failure;
        this.time = time;
        this.message = message;
        this.checked = checked;
    }

    static SymbolResult of(String name, S7Data octets, S7Value value, Instant time, int message, boolean checked) {
        return new SymbolResult(name, octets, Objects.requireNonNull(value, "value"), null, time, message, checked);
    }

    static SymbolResult failed(String name, S7Data octets, S7Exception failure, Instant time) {
        return new SymbolResult(name, octets, null, Objects.requireNonNull(failure, "failure"), time, 0, false);
    }

    /**
     * Returns the name, as the application gave it.
     *
     * @return the name
     */
    public String name() {
        return name;
    }

    /**
     * Returns the name, as {@link #name()}.
     *
     * @return the name
     */
    @Override
    public String point() {
        return name;
    }

    /**
     * Tells whether there is a value.
     *
     * @return {@code true} if {@link #value()} returns a value
     */
    @Override
    public boolean isSuccess() {
        return failure == null;
    }

    /**
     * Returns the value. An array has all its values, the last index of the name moving fastest.
     *
     * @return the value
     * @throws S7Exception if the CPU gave no value: the failure of {@link #failure()}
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
     * @return the failure, or empty
     */
    @Override
    public Optional<S7Exception> failure() {
        return Optional.ofNullable(failure);
    }

    /**
     * Returns the octets that the CPU sent for the variable, in the form of the protocol: one octet of flags, one with the
     * type of the value, then the value. An array has this form for each of its values, one after the other.
     *
     * <p>They are <strong>not</strong> the octets in the memory of the CPU, and some numbers have a variable length. To
     * get those of a data block without optimized access, read an address.
     *
     * @return the octets, also when they are not a value of the data type; empty when the CPU sent none
     */
    @Override
    public Optional<S7Data> octets() {
        return Optional.ofNullable(octets);
    }

    /**
     * Returns when the client got the value, or knew the failure. It is the clock of the client, not that of the CPU.
     *
     * @return the time
     */
    @Override
    public Instant time() {
        return time;
    }

    /**
     * Returns the message that held the value. Values with the same number come from one message of the CPU.
     *
     * @return the number; empty after a failure, for a value of a subscription, and for an array that needed several messages:
     *         the program can have changed it between two of them
     */
    @Override
    public OptionalInt message() {
        return message == 0 ? OptionalInt.empty() : OptionalInt.of(message);
    }

    /**
     * Tells whether a request for this variable left the client. A name that the program does not have is not asked.
     *
     * @return {@code false} if the CPU was not asked for the value
     */
    @Override
    public boolean attempted() {
        return failure == null || failure.delivery() != Delivery.NOT_SENT;
    }

    /**
     * Tells whether the CPU checked that its program is still the one that gave the names. Without this check, a value read
     * after a change of the program can be that of another variable, until the next connection.
     *
     * @return {@code true} if the CPU checked it; {@code false} after a failure, and for a CPU that gives no checksums
     */
    public boolean programChecked() {
        return checked;
    }

    boolean sameAs(SymbolResult other) {
        return other != null && Objects.equals(value, other.value)
                && (failure == null ? other.failure == null : other.failure != null
                        && failure.getMessage().equals(other.failure.getMessage()));
    }

    /**
     * Returns the name and the outcome. The text never holds the value.
     *
     * @return the text
     */
    @Override
    public String toString() {
        return "SymbolResult[" + name + ", " + (failure == null ? "success" : failure.getMessage()) + "]";
    }
}

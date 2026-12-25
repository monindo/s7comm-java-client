package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.FailureClass;
import com.monindo.protocol.s7comm.InstallerHint;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7Value;
import java.io.Serial;
import java.util.Optional;

/**
 * The CPU confirmed a write, but the read after it did not give the same value. {@link S7Client#writeVerified} and the same method of
 * {@link com.monindo.protocol.s7comm.client.plus.S7PlusClient S7PlusClient} make it.
 * There are two cases:
 *
 * <ul>
 * <li>{@link #readBackOctets()} is present: the CPU holds another value. The program can have changed it already.</li>
 * <li>{@link #readBackOctets()} is empty: the read failed, and the {@link #getCause() cause} tells why.</li>
 * </ul>
 */
public final class WriteNotVerifiedException extends S7Exception {

    @Serial
    private static final long serialVersionUID = 1L;

    /** What was written. */
    private final transient S7Value written;
    /** What was read, or null. */
    private final transient S7Value readBack;
    /** The octets that were sent. */
    private final transient S7Data writtenOctets;
    /** The octets that were read, or null. */
    private final transient S7Data readBackOctets;

    /**
     * Creates the failure.
     *
     * @param point         the address or the name of the variable
     * @param written       the value that the CPU confirmed
     * @param writtenOctets the octets that were sent
     * @param read          the read after the write
     */
    public WriteNotVerifiedException(String point, S7Value written, S7Data writtenOctets, PointResult read) {
        super("the CPU confirmed the write to " + point + ", but " + (read.octets().isPresent()
                ? "it holds another value" : "the read after it failed: " + read.failure().orElseThrow().getMessage()),
                Delivery.ANSWERED, read.failure().map(S7Exception::failureClass).orElse(FailureClass.DATA),
                read.failure().map(S7Exception::hints).orElseGet(java.util.List::of).toArray(InstallerHint[]::new));
        read.failure().ifPresent(this::initCause);
        this.written = written;
        this.writtenOctets = writtenOctets;
        this.readBack = read.isSuccess() ? read.value() : null;
        this.readBackOctets = read.octets().orElse(null);
    }

    /**
     * Returns the value that the CPU confirmed.
     *
     * @return the value of the write
     */
    public S7Value written() {
        return written;
    }

    /**
     * Returns the value that the CPU holds.
     *
     * @return the value, or empty if the read failed or its octets are not a value of the type
     */
    public Optional<S7Value> readBack() {
        return Optional.ofNullable(readBack);
    }

    /**
     * Returns the octets that were sent.
     *
     * @return the octets; of a text, the present length and the characters
     */
    public S7Data writtenOctets() {
        return writtenOctets;
    }

    /**
     * Returns the octets that the CPU holds.
     *
     * @return all octets of the variable, as {@link PointResult#octets()}, or empty if the read failed
     */
    public Optional<S7Data> readBackOctets() {
        return Optional.ofNullable(readBackOctets);
    }
}

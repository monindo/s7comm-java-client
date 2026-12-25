package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.InstallerHint;
import com.monindo.protocol.s7comm.S7Exception;
import java.io.Serial;

/**
 * The CPU has a part of a value, and not the rest. This happens to a write in several messages
 * ({@link S7Client.Builder#allowSplitWrites(boolean) allowSplitWrites}, also in the client of S7comm-plus) and to an array of texts. The
 * {@link #getCause() cause} tells why the rest was not written. Read the variable before you write it again.
 */
public final class PartialWriteException extends S7Exception {

    @Serial
    private static final long serialVersionUID = 1L;

    /** The octets that the CPU confirmed. */
    private final int confirmedOctets;
    /** The octets of the whole write. */
    private final int totalOctets;

    /**
     * Creates the failure.
     *
     * @param point           the address or the name of the variable
     * @param confirmedOctets the octets that the CPU confirmed
     * @param totalOctets     the octets of the whole write
     * @param cause           why the rest was not written
     */
    public PartialWriteException(String point, int confirmedOctets, int totalOctets, S7Exception cause) {
        super("the CPU confirmed only " + confirmedOctets + " of the " + totalOctets + " octets for " + point + ": "
                + cause.getMessage(), cause.delivery() == Delivery.NOT_SENT ? Delivery.ANSWERED : cause.delivery(),
                cause.failureClass(), cause.hints().toArray(InstallerHint[]::new));
        initCause(cause);
        this.confirmedOctets = confirmedOctets;
        this.totalOctets = totalOctets;
    }

    /**
     * Returns the number of octets that the CPU confirmed.
     *
     * @return 1 or more. If {@link #delivery()} is {@link Delivery#UNKNOWN}, more octets can be in the CPU
     */
    public int confirmedOctets() {
        return confirmedOctets;
    }

    /**
     * Returns the number of octets of the whole write.
     *
     * @return the number; for a text at an address, only the present length and the characters
     *         count; for a write by name, the octets of the values as they are sent
     */
    public int totalOctets() {
        return totalOctets;
    }
}

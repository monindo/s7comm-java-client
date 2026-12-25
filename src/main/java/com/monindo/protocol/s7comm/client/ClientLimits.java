package com.monindo.protocol.s7comm.client;

import java.time.Duration;
import java.util.Objects;

/**
 * The bounds of one client. Every bound protects the application from a slow, faulty or hostile CPU: the client refuses
 * what goes over a bound, and never makes a buffer larger because a CPU asks.
 *
 * <p>To change one bound, copy the defaults and give the result to {@link S7Client.Builder#limits Builder.limits}:
 * {@snippet class=JavadocSnippetsTest region=limits}
 *
 * @param parallelJobs   the jobs without an answer that the client asks for, 1 to 32; the CPU can grant fewer;
 *                       default 8
 * @param queuedJobs     the jobs that wait behind them; more fail with
 *                       {@link com.monindo.protocol.s7comm.OverloadException}; default 256
 * @param requestTimeout the deadline of one job, the wait in the queue included; when it passes, the request fails with
 *                       {@link com.monindo.protocol.s7comm.S7TimeoutException}; default 3 seconds
 * @param connectTimeout the deadline to open the connection, from the TCP connection to the end of the negotiation;
 *                       default 5 seconds
 * @param pduLength      the message length that the client asks for, 128 to 8192 octets; the CPU can grant less;
 *                       default 960
 * @param answerOctets   the largest status list, block list or block that the client joins from several messages;
 *                       default 1 MiB
 */
public record ClientLimits(int parallelJobs, int queuedJobs, Duration requestTimeout, Duration connectTimeout,
        int pduLength, int answerOctets) {

    /** The smallest message length that the client works with. */
    public static final int MIN_PDU_LENGTH = 128;
    /** The largest message length that the client can ask for. */
    public static final int MAX_PDU_LENGTH = 8_192;

    /**
     * Checks the bounds.
     *
     * @throws IllegalArgumentException if a bound is out of its range
     * @throws NullPointerException     if a time is {@code null}
     */
    public ClientLimits {
        check(parallelJobs >= 1 && parallelJobs <= 32, "parallelJobs must be 1 to 32");
        check(queuedJobs >= 1, "queuedJobs must be positive");
        check(Objects.requireNonNull(requestTimeout, "requestTimeout").compareTo(Duration.ZERO) > 0,
                "requestTimeout must be positive");
        check(Objects.requireNonNull(connectTimeout, "connectTimeout").compareTo(Duration.ZERO) > 0,
                "connectTimeout must be positive");
        check(pduLength >= MIN_PDU_LENGTH && pduLength <= MAX_PDU_LENGTH, "pduLength must be 128 to 8192");
        check(answerOctets >= 1, "answerOctets must be positive");
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }

    /**
     * Returns the default bounds, which the parameters list.
     *
     * @return the defaults
     */
    public static ClientLimits defaults() {
        return new ClientLimits(8, 256, Duration.ofSeconds(3), Duration.ofSeconds(5), 960, 1 << 20);
    }
}

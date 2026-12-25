package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.S7Exception;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Optional;

/** The time without a new attempt after a failed connection. It doubles with each failure. Loop thread only. */
final class Backoff {

    private static final SecureRandom RANDOM = new SecureRandom();

    private final Duration first;
    private final Duration longest;
    private final double jitter;
    private final String setting;
    private Duration delay = Duration.ZERO;
    private long end;
    private Optional<S7Exception> reason = Optional.empty();

    /** Without a delay when {@code first} is 0. The refusals name the setting. */
    Backoff(Duration first, Duration longest, double jitter, String setting) {
        this.first = first;
        this.longest = longest;
        this.jitter = jitter;
        this.setting = setting;
    }

    /** Starts the next time. {@return its length in ms, or 0 when the delay is off} */
    long failed(S7Exception failure) {
        delay = delay.isZero() ? first : delay.multipliedBy(2);
        if (delay.compareTo(longest) > 0) {
            delay = longest;
        }
        long nanos = (long) (delay.toNanos() * (1 + jitter * RANDOM.nextDouble()));
        reason = nanos > 0 ? Optional.of(failure) : Optional.empty();
        end = System.nanoTime() + nanos;
        return Duration.ofNanos(nanos).toMillis();
    }

    /** The CPU answers, or the application wants the next connection at once. */
    void reset() {
        delay = Duration.ZERO;
        reason = Optional.empty();
    }

    /** {@return the failure of a request in this time, or empty when it may connect} */
    Optional<S7Exception> refusal() {
        long left = Duration.ofNanos(end - System.nanoTime()).toMillis();
        return reason.filter(r -> end - System.nanoTime() > 0).map(r -> new ConnectionClosedException(
                "the client does not connect for " + (left + 1) + " ms, because the last attempt failed: " + r.getMessage()
                        + "; see " + setting, r));
    }
}

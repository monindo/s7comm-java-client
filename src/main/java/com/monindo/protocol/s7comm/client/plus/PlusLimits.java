package com.monindo.protocol.s7comm.client.plus;

import java.time.Duration;
import java.util.Objects;

/**
 * The bounds of a {@link S7PlusClient}.
 *
 * @param requestTimeout the longest wait for an answer. The connection ends after it.
 * @param browseTimeout  the longest wait for the description of the program. A large project needs several seconds.
 * @param connectTimeout the longest time to open the session, TLS and password included. Without TLS, the client can need several
 *                       connections, and the time is for each one.
 * @param answerOctets   the longest answer in octets
 * @param queuedRequests the most requests that wait for the ones before them
 * @param listedSymbols  the most variables that one list holds
 * @param browseStep     the most entries of one step of {@link S7PlusClient#browse(String, int)}
 * @param subscriptions  the most subscriptions of the CPU that one {@link SymbolSubscription} takes. Each one holds about 25
 *                       values
 * @param quietCheck     how long a subscription can send nothing before the client reads its values, to know that the CPU
 *                       still serves it
 */
public record PlusLimits(Duration requestTimeout, Duration browseTimeout, Duration connectTimeout, int answerOctets,
        int queuedRequests, int listedSymbols, int browseStep, int subscriptions, Duration quietCheck) {

    private static final int MOST_SUBSCRIPTIONS = 255;

    /**
     * Checks the bounds.
     *
     * @throws IllegalArgumentException if a bound is not positive, or {@code answerOctets} is under 65536
     * @throws NullPointerException     if a time is {@code null}
     */
    public PlusLimits {
        check(Objects.requireNonNull(requestTimeout, "requestTimeout").compareTo(Duration.ZERO) > 0,
                "requestTimeout must be positive");
        check(Objects.requireNonNull(browseTimeout, "browseTimeout").compareTo(Duration.ZERO) > 0,
                "browseTimeout must be positive");
        check(Objects.requireNonNull(connectTimeout, "connectTimeout").compareTo(Duration.ZERO) > 0,
                "connectTimeout must be positive");
        check(answerOctets >= 1 << 16, "answerOctets must be 65536 or more");
        check(queuedRequests >= 1, "queuedRequests must be positive");
        check(listedSymbols >= 1, "listedSymbols must be positive");
        check(browseStep >= 1, "browseStep must be positive");
        check(subscriptions >= 1 && subscriptions <= MOST_SUBSCRIPTIONS, "subscriptions must be 1 to 255");
        check(Objects.requireNonNull(quietCheck, "quietCheck").compareTo(Duration.ZERO) > 0, "quietCheck must be positive");
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }

    /**
     * Returns the default bounds: 5 s for a request, 30 s for the description of the program, 10 s to connect, 32 MiB for
     * an answer, 1024 requests that wait, 200000 variables in a list, 1000 entries in a step, 8 subscriptions and 10 s without a
     * message.
     *
     * @return the bounds
     */
    public static PlusLimits defaults() {
        return new PlusLimits(Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(10), 1 << 25, 1_024,
                200_000, 1_000, 8, Duration.ofSeconds(10));
    }
}

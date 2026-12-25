package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.client.AddressResolver;
import com.monindo.protocol.s7comm.client.ClientLimits;
import com.monindo.protocol.s7comm.client.ModeTransition;
import java.time.Duration;
import java.util.function.Consumer;

/**
 * How a session connects.
 *
 * @param host             the name or address of the CPU
 * @param port             its port
 * @param resolver         gives the address of each connection
 * @param calling          the TSAP of the client
 * @param called           the TSAP of the CPU
 * @param limits           the bounds
 * @param firstDelay       the time after a first failure in which no request connects
 * @param longestDelay     the bound of this time; it doubles with each failure
 * @param jitter           the largest random part to add, as a part of the delay
 * @param onModeTransition the receiver of the mode transitions, or {@code null}
 */
public record ConnectSettings(String host, int port, AddressResolver resolver, Tsap calling, Tsap called,
        ClientLimits limits, Duration firstDelay, Duration longestDelay, double jitter,
        Consumer<ModeTransition> onModeTransition) {
}

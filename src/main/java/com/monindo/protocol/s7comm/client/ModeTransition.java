package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.CpuState;
import java.time.Instant;

/**
 * A CPU told that its operating state changed. {@link S7Client.Builder#onModeTransition} receives it.
 *
 * @param state the new state; {@link CpuState#UNKNOWN} if the code of the message has no state here
 * @param time  when the client got the message, by its own clock
 */
public record ModeTransition(CpuState state, Instant time) {
}

package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.S7Exception;

/**
 * Receives the values of a {@link SymbolSubscription}. It runs on the callback executor, one call after the other.
 *
 * <p>If it is slower than the CPU, it gets the latest value of each variable, and {@link #dropped(int)} tells how many
 * values it did not get.
 */
@FunctionalInterface
public interface SymbolListener {

    /**
     * A variable has its first value, or changed.
     *
     * @param result the name, with the value or the reason why there is none
     */
    void changed(SymbolResult result);

    /**
     * The CPU sends no values for now, for example because the connection ended. The subscription tries again.
     *
     * @param failure the reason
     */
    default void failed(S7Exception failure) {
    }

    /**
     * The CPU sends values again after {@link #failed(S7Exception)}. {@link #changed(SymbolResult)} gives every variable
     * again after this call, also those that did not change.
     */
    default void restarted() {
    }

    /**
     * New values took the place of older ones that this listener was too slow to get.
     *
     * @param count how many values it did not get since the last call
     */
    default void dropped(int count) {
    }
}

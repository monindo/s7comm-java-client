package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.S7Exception;

/** Receives the changes that {@link S7Client#watch S7Client.watch} finds. It runs on the callback executor. */
@FunctionalInterface
public interface WatchListener {

    /**
     * A value, or the reason why there is none, is new or changed.
     *
     * @param result the new result
     */
    void changed(ReadResult result);

    /**
     * The CPU did not answer a read or a part of it, for example because the connection ended. The values that did arrive
     * went to {@link #changed(ReadResult)} before. The watch goes on. After the next read that
     * succeeds, {@link #changed(ReadResult)} gives every value again.
     *
     * @param failure the reason
     */
    default void failed(S7Exception failure) {
    }
}

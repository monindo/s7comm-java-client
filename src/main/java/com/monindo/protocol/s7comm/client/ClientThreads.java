package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.client.internal.SharedLoop;
import com.monindo.protocol.s7comm.diagnostics.Statistics;

/**
 * One network thread for many clients. Without it, each client has two threads of its own. Use it for an application with
 * hundreds of CPUs.
 * {@snippet class=JavadocSnippetsTest region=client-threads}
 *
 * <p>The clients stay independent. Each one has its own connection, queue and limits. Its callbacks run on virtual threads,
 * one after the other: a callback that blocks stops only the callbacks of its own client. {@link S7Client#close()} ends one
 * client and no other. A {@link com.monindo.protocol.s7comm.client.plus.S7PlusClient S7PlusClient} can use the same thread.
 */
public final class ClientThreads implements AutoCloseable {

    static {
        SharedLoop.access(threads -> ((ClientThreads) threads).shared);
    }

    private final SharedLoop shared = new SharedLoop();

    private ClientThreads() {
    }

    /**
     * Starts the thread.
     *
     * @return the threads; close them after use
     */
    public static ClientThreads create() {
        return new ClientThreads();
    }

    /**
     * Returns the counters of the shared thread. The events of a client are in {@link S7Client#statistics()}.
     *
     * @return a snapshot
     */
    public Statistics statistics() {
        return shared.statistics();
    }

    /** Closes the clients that still use the thread, then stops it. A second call does nothing. */
    @Override
    public void close() {
        shared.close();
    }
}

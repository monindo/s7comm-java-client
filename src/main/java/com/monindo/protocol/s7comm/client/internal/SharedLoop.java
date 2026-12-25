package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.diagnostics.Statistics;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.transport.EventLoop;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/** The network thread of several clients, and the clients that use it. */
public final class SharedLoop {

    /** Set by the public class that holds the loop: the packages of the two clients have no other way to it. */
    private static volatile Function<Object, SharedLoop> access = threads -> {
        throw new IllegalStateException("no shared threads exist");
    };

    private final Diagnostics diagnostics = new Diagnostics(e -> {
    }, Runnable::run);
    private final EventLoop loop = EventLoop.start("s7comm-clients-io", diagnostics);
    private final Set<Runnable> clients = new HashSet<>();
    private boolean closed;

    /** Starts the thread. */
    public SharedLoop() {
        // The fields did it.
    }

    /**
     * Says how to get the loop out of the public class.
     *
     * @param newAccess gives the loop
     */
    public static void access(Function<Object, SharedLoop> newAccess) {
        access = newAccess;
    }

    /**
     * Gets the loop out of the public class.
     *
     * @param threads the public object
     * @return its loop
     */
    public static SharedLoop of(Object threads) {
        return access.apply(threads);
    }

    /** {@return the loop} */
    public EventLoop loop() {
        return loop;
    }

    /**
     * Adds a client.
     *
     * @param close closes the client
     * @throws IllegalStateException if the threads are closed
     */
    public void add(Runnable close) {
        synchronized (clients) {
            if (closed) {
                throw new IllegalStateException("the ClientThreads are closed");
            }
            clients.add(close);
        }
    }

    /**
     * Removes a client that is closed.
     *
     * @param close the same object as in {@link #add}
     */
    public void remove(Runnable close) {
        synchronized (clients) {
            clients.remove(close);
        }
    }

    /** {@return the counters of the thread} */
    public Statistics statistics() {
        return diagnostics.statistics();
    }

    /** Closes the clients, then stops the thread. */
    public void close() {
        List<Runnable> open;
        synchronized (clients) {
            closed = true;
            open = List.copyOf(clients);
        }
        open.forEach(Runnable::run);
        loop.close();
    }
}

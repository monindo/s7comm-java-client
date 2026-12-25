package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.client.internal.Core;
import com.monindo.protocol.s7comm.transport.EventLoop;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * A read that the client repeats. {@link S7Client#watch S7Client.watch} makes it. The next read starts one interval
 * after the start of the last one, or when the last one ends if that is later.
 */
public final class Watch implements AutoCloseable {

    private final Core core;
    private final Duration interval;
    private final Supplier<CompletionStage<List<ReadResult>>> read;
    private final WatchListener listener;
    /** The last results, or null when the next ones all count as new. Callback order only. */
    private List<ReadResult> last;
    private volatile boolean closed;

    /** Tells that the client is closed. */
    private final BooleanSupplier ended;

    Watch(Core core, BooleanSupplier ended, Duration interval, Supplier<CompletionStage<List<ReadResult>>> read, WatchListener listener) {
        this.core = core;
        this.ended = ended;
        this.interval = interval;
        this.read = read;
        this.listener = listener;
        poll();
    }

    private void poll() {
        closed |= ended.getAsBoolean(); // The thread of the client can live longer than the client.
        if (closed) {
            return;
        }
        long start = System.nanoTime();
        read.get().whenComplete((results, failure) -> {
            try {
                if (!closed) {
                    core.guard(() -> report(results, failure));
                }
            } finally {
                Duration left = interval.minusNanos(System.nanoTime() - start);
                schedule(left.isNegative() ? Duration.ZERO : left);
            }
        });
    }

    private void schedule(Duration delay) {
        EventLoop loop = core.loop();
        try {
            loop.execute(() -> loop.schedule(delay, this::poll));
        } catch (RejectedExecutionException e) {
            closed = true; // The client is closed.
        }
    }

    private synchronized void report(List<ReadResult> results, Throwable failure) {
        if (failure != null) {
            last = null;
            listener.failed((S7Exception) Core.cause(failure));
            return;
        }
        List<ReadResult> before = last;
        S7Exception silent = null;
        for (int i = 0; i < results.size() && !closed; i++) {
            ReadResult r = results.get(i);
            S7Exception e = r.failure().orElse(null);
            if (e != null && e.delivery() != Delivery.ANSWERED) {
                silent = silent == null ? e : silent;
            } else if (before == null || !same(before.get(i), r)) {
                core.guard(() -> listener.changed(r));
            }
        }
        last = silent == null ? results : null;
        if (silent != null && !closed) {
            listener.failed(silent);
        }
    }

    static boolean same(ReadResult a, ReadResult b) {
        if (a.isSuccess() != b.isSuccess()) {
            return false;
        }
        return a.isSuccess() ? Objects.equals(a.value(), b.value())
                : a.failure().orElseThrow().getMessage().equals(b.failure().orElseThrow().getMessage());
    }

    /** Stops the reads. A callback that runs at this moment can still end. A second call does nothing. */
    @Override
    public void close() {
        closed = true;
    }
}

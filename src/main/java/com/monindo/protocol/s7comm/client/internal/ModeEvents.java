package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.client.ModeTransition;
import java.time.Duration;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;

/**
 * Gives mode transitions to the application, at most one in 100 ms and one at a time. A newer one replaces one that waits, so
 * the last state always arrives. Loop thread only.
 */
final class ModeEvents {

    private static final Duration SPACE = Duration.ofMillis(100);

    private final Core core;
    private final Consumer<ModeTransition> receiver;
    private ModeTransition waiting;
    /** One is on its way to the application, or a timer runs. */
    private boolean busy;
    private long free = System.nanoTime();

    ModeEvents(Core core, Consumer<ModeTransition> receiver) {
        this.core = core;
        this.receiver = receiver;
    }

    void offer(ModeTransition event) {
        waiting = event;
        next();
    }

    private void next() {
        if (busy || waiting == null) {
            return;
        }
        busy = true;
        long wait = free - System.nanoTime();
        if (wait > 0) {
            core.loop().schedule(Duration.ofNanos(wait), this::deliver);
        } else {
            deliver();
        }
    }

    private void deliver() {
        ModeTransition event = waiting;
        waiting = null;
        free = System.nanoTime() + SPACE.toNanos();
        try {
            core.callbacks().execute(() -> {
                core.guard(() -> receiver.accept(event));
                ended();
            });
        } catch (RejectedExecutionException e) {
            busy = false; // The executor of the application takes nothing more.
        }
    }

    private void ended() {
        try {
            core.loop().execute(() -> {
                busy = false;
                next();
            });
        } catch (RejectedExecutionException e) {
            waiting = null; // The client is closed.
        }
    }
}

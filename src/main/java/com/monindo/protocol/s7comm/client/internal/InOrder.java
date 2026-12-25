package com.monindo.protocol.s7comm.client.internal;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

/** Runs tasks one after the other, on a virtual thread that exists only while there are tasks. */
public final class InOrder implements Executor {

    private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
    private final AtomicInteger waiting = new AtomicInteger();

    /** An executor without tasks. */
    public InOrder() {
        // Nothing starts before the first task.
    }

    @Override
    public void execute(Runnable task) {
        tasks.add(task);
        if (waiting.getAndIncrement() == 0) {
            start();
        }
    }

    private void start() {
        Thread.ofVirtual().name("s7comm-client-callback").start(this::drain);
    }

    private void drain() {
        boolean more = true;
        while (more) {
            boolean ended = false;
            try {
                tasks.remove().run();
                ended = true;
            } finally {
                more = waiting.decrementAndGet() > 0;
                if (!ended && more) {
                    start(); // The task ends this thread with its failure. The others still run.
                }
            }
        }
    }
}

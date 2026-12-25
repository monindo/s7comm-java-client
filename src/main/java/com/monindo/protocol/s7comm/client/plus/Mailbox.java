package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.client.internal.Core;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;

/**
 * What waits for a listener. It keeps the order of the calls with every executor, and holds at most one value for each
 * variable before and after a loss.
 */
final class Mailbox {

    /** A value that waits. A newer one takes its place. */
    private static final class Slot {
        private SymbolResult result;
    }

    /** The CPU sends no values. */
    private record Loss(S7Exception failure) {
    }

    private static final Object RESTART = new Object();

    private final Core core;
    private final SymbolListener listener;
    private final ArrayDeque<Object> waiting = new ArrayDeque<>();
    /** The slots of the values after the last loss. */
    private final Map<Integer, Slot> slots = new HashMap<>();
    private int dropped;
    private boolean running;
    private boolean closed;

    Mailbox(Core core, SymbolListener listener) {
        this.core = core;
        this.listener = listener;
    }

    synchronized void value(int variable, SymbolResult result) {
        Slot s = slots.get(variable);
        if (s != null) {
            s.result = result;
            dropped++;
            return;
        }
        Slot fresh = new Slot();
        fresh.result = result;
        slots.put(variable, fresh);
        waiting.add(fresh);
        start();
    }

    synchronized void lost(S7Exception failure) {
        boolean after = false;
        // A loss that the listener does not know yet, and all after it, say nothing more than this one.
        for (Iterator<Object> i = waiting.iterator(); i.hasNext();) {
            Object o = i.next();
            after |= o instanceof Loss;
            if (after) {
                dropped += o instanceof Slot ? 1 : 0;
                i.remove();
            }
        }
        slots.clear();
        waiting.add(new Loss(failure));
        start();
    }

    synchronized void restarted() {
        waiting.add(RESTART);
        start();
    }

    synchronized void close() {
        closed = true;
        waiting.clear();
        slots.clear();
    }

    private void start() {
        if (running || closed) {
            return;
        }
        running = true;
        try {
            core.callbacks().execute(this::drain);
        } catch (RejectedExecutionException e) {
            close(); // The client is closed.
        }
    }

    private void drain() {
        Runnable next;
        while ((next = next()) != null) {
            core.guard(next);
        }
    }

    private synchronized Runnable next() {
        if (closed || waiting.isEmpty()) {
            running = false;
            return null;
        }
        if (dropped > 0) {
            int count = dropped;
            dropped = 0;
            return () -> listener.dropped(count);
        }
        return switch (waiting.remove()) {
            case Slot s -> {
                slots.values().remove(s);
                SymbolResult r = s.result;
                yield () -> listener.changed(r);
            }
            case Loss l -> () -> listener.failed(l.failure);
            default -> listener::restarted;
        };
    }
}

package com.monindo.protocol.s7comm.client.internal;

/** What other threads may ask about a session. The loop thread sets it. */
final class SessionStatus {

    private volatile boolean connected;
    private volatile boolean closed;

    boolean connected() {
        return connected;
    }

    void connected(boolean now) {
        connected = now;
    }

    boolean closed() {
        return closed;
    }

    void close() {
        closed = true;
    }
}

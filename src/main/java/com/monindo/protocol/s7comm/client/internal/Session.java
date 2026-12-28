package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.client.ClientLimits;
import com.monindo.protocol.s7comm.client.ConnectionInfo;
import com.monindo.protocol.s7comm.client.ModeTransition;
import com.monindo.protocol.s7comm.codec.Cotp;
import com.monindo.protocol.s7comm.codec.Cyclic;
import com.monindo.protocol.s7comm.codec.ModeTransitions;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Setup;
import com.monindo.protocol.s7comm.codec.UserData;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.support.AnomalyReports;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.support.Failures;
import com.monindo.protocol.s7comm.support.MessageRedaction;
import com.monindo.protocol.s7comm.transport.EventLoop;
import com.monindo.protocol.s7comm.transport.FramedTcp;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Function;

/**
 * The connection to one CPU: TCP, COTP and the S7 negotiation. It connects when a job waits and keeps the connection
 * until a failure. All state is confined to the loop thread, and the stages that it returns complete there.
 */
public final class Session {

    private static final int SOURCE_REFERENCE = 1;
    private static final int TPDU = Cotp.TPDU_1024;
    private static final int PACKET_OVERHEAD = 64;
    private static final int PENDING_SEND = 1 << 18;
    private static final Duration PARTIAL = Duration.ofSeconds(10);
    private static final String QUEUE_FULL = "too many jobs wait; see ClientLimits queuedJobs";

    private enum State { IDLE, RESOLVE, TCP, COTP, SETUP, READY }

    /** Receives what the CPU sends for one subscription. Loop thread only. */
    public interface Subscriber {

        /**
         * New values.
         *
         * @param values the data of the message
         * @throws MalformedMessageException if it does not fit the subscription
         */
        void values(S7Data values);

        /**
         * The connection ended, and the subscription with it.
         *
         * @param failure the reason
         */
        void lost(S7Exception failure);
    }

    /** Sends the jobs of an exclusive request. */
    public interface Sender {

        /**
         * Sends a job, as {@link Session#submit}.
         *
         * @param job the job
         * @return the answer
         */
        CompletableFuture<Pdu> submit(Pdu job);
    }

    /** A job that waits to be sent or answered. Without a job, it is the turn of an exclusive request. */
    private static final class Pending {
        final Pdu job;
        final CompletableFuture<Pdu> answer = new CompletableFuture<>();
        EventLoop.Timer timer;
        long sent;

        Pending(Pdu job) {
            this.job = job;
        }

        void cancelTimer() {
            if (timer != null) {
                timer.cancel();
            }
        }
    }

    private final Core core;
    private final EventLoop loop;
    private final Diagnostics diagnostics;
    private final ConnectSettings settings;
    private final ModeEvents modes;
    private final ClientLimits limits;
    private final String peer;
    private final ArrayDeque<Pending> queue = new ArrayDeque<>();
    /** The jobs of the exclusive request. */
    private final ArrayDeque<Pending> exclusive = new ArrayDeque<>();
    /** The turn of the exclusive request that runs, or null. */
    private Pending turn;
    /** The jobs that were sent, by reference. */
    private final Map<Integer, Pending> flying = new LinkedHashMap<>();
    /** The references of jobs that timed out and that the CPU can still answer. */
    private final Set<Integer> late = new HashSet<>();
    /** The receivers of the subscriptions of this connection, by identifier. */
    private final Map<Integer, Subscriber> subscribers = new HashMap<>();
    private final AnomalyReports reports;
    /** The message in work, for the anomaly reports. */
    private S7Data handled = S7Data.empty();
    private MessageRedaction.Layer layer = MessageRedaction.Layer.COTP;
    private Throwable reported;
    private State state = State.IDLE;
    private FramedTcp tcp;
    private EventLoop.Timer opening;
    private Cotp.Joiner joiner;
    private ConnectionInfo info;
    private CompletableFuture<ConnectionInfo> ready;
    private int reference;
    private int generation;
    /** The resolver of the application runs. */
    private boolean resolving;
    /** The CPU answered a job of this connection. */
    private boolean answered;
    private final Backoff backoff;
    private final SessionStatus status = new SessionStatus();

    /**
     * A session that is not connected yet.
     *
     * @param core     what the client shares
     * @param settings how to connect
     */
    public Session(Core core, ConnectSettings settings) {
        this.core = core;
        this.loop = core.loop();
        this.diagnostics = core.diagnostics();
        this.reports = core.reports();
        this.settings = settings;
        this.backoff = new Backoff(settings.firstDelay(), settings.longestDelay(), settings.jitter(),
                "S7Client.Builder reconnectDelay");
        this.limits = settings.limits();
        this.peer = settings.host() + ":" + settings.port();
        this.modes = settings.onModeTransition() == null ? null : new ModeEvents(core, settings.onModeTransition());
    }

    /**
     * Runs a request on the loop thread, when the connection is open.
     *
     * @param <T>     the type of the result
     * @param request the request; it gets what the CPU granted
     * @return the result; it completes on the loop thread
     */
    public <T> CompletableFuture<T> run(Function<ConnectionInfo, CompletableFuture<T>> request) {
        return run(request, false);
    }

    /**
     * Opens the connection, also during the delay after a failure.
     *
     * @return what the CPU granted
     */
    public CompletableFuture<ConnectionInfo> connectNow() {
        return run(CompletableFuture::completedFuture, true);
    }

    private <T> CompletableFuture<T> run(Function<ConnectionInfo, CompletableFuture<T>> request, boolean now) {
        CompletableFuture<T> result = new CompletableFuture<>();
        try {
            loop.execute(() -> open(now).thenCompose(request).whenComplete((value, failure) -> {
                if (failure == null) {
                    result.complete(value);
                } else {
                    undecoded(failure);
                    result.completeExceptionally(Core.cause(failure));
                }
            }));
        } catch (RejectedExecutionException e) {
            result.completeExceptionally(new ConnectionClosedException("the client is closed", Delivery.NOT_SENT));
        }
        return result;
    }

    /**
     * Tells that the message in work does not decode, unless that is known already. Loop thread only.
     *
     * @param failure the failure of a request
     */
    public void undecoded(Throwable failure) {
        Throwable cause = Core.cause(failure);
        if (cause instanceof MalformedMessageException && cause != reported
                && (cause.getCause() == null || cause.getCause() != reported)) {
            reported = cause;
            String detail = cause.getMessage();
            if (reports != null) {
                detail = reports.report(DiagnosticEvent.Type.SECURITY_MALFORMED, layer, handled, detail);
            }
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_MALFORMED, peer, detail);
        }
    }

    /** {@return a number that changes with each connection; loop thread only} */
    int generation() {
        return generation;
    }

    /** {@return {@code true} while requests can go to the CPU} */
    public boolean isConnected() {
        return status.connected();
    }

    /** {@return {@code true} after {@link #close()}} */
    public boolean isClosed() {
        return status.closed();
    }

    private CompletableFuture<ConnectionInfo> open(boolean now) {
        if (status.closed()) {
            return CompletableFuture.failedFuture(new ConnectionClosedException("the client is closed", Delivery.NOT_SENT));
        }
        if (ready == null) {
            Optional<S7Exception> refusal = now ? Optional.empty() : backoff.refusal();
            if (refusal.isPresent()) {
                return CompletableFuture.failedFuture(refusal.get());
            }
            ready = new CompletableFuture<>();
            CompletableFuture<ConnectionInfo> mine = ready;
            connect();
            return mine;
        }
        return ready;
    }

    private void connect() {
        state = State.RESOLVE;
        answered = false;
        opening = loop.schedule(limits.connectTimeout(),
                () -> fail("the connection was not open in time", new S7TimeoutException(
                        "the connection to the CPU was not open in time; see ClientLimits connectTimeout")));
        resolve();
    }

    /** Asks for the address, away from the loop thread: it can take long. */
    private void resolve() {
        if (resolving) {
            return; // An earlier connection asked. Its end starts this one.
        }
        resolving = true;
        int mine = generation;
        Resolution.start(settings.resolver(), settings.host(), core, (address, failure) -> resolved(mine, address, failure));
    }

    private void resolved(int mine, InetAddress address, Throwable failure) {
        resolving = false;
        if (state != State.RESOLVE) {
            return;
        }
        if (mine != generation) {
            resolve();
            return;
        }
        if (failure == null) {
            connect(new InetSocketAddress(address, settings.port()));
            return;
        }
        String reason = failure instanceof UnknownHostException ? "unknown host"
                : "the address resolver refused: " + failure.getMessage();
        ConnectionClosedException e = new ConnectionClosedException(reason, Delivery.NOT_SENT);
        e.initCause(failure);
        fail(reason, e);
    }

    private void connect(InetSocketAddress address) {
        try {
            state = State.TCP;
            tcp = FramedTcp.connect(loop, address, new FramedTcp.Bounds(
                    Math.max(limits.pduLength(), 1 << TPDU) + PACKET_OVERHEAD, PENDING_SEND, PARTIAL), new Receiver());
        } catch (IOException e) {
            String reason = "connect failed: " + e.getMessage();
            fail(reason, new ConnectionClosedException(reason));
        }
    }

    /** Ignores what an earlier connection still delivers. */
    private final class Receiver implements FramedTcp.Listener {
        private final int mine = generation;

        @Override
        public void connected() {
            if (mine == generation) {
                state = State.COTP;
                tcp.send(new Cotp.Connect(false, 0, SOURCE_REFERENCE, TPDU, tsap(settings.calling()),
                        tsap(settings.called())).encode());
            }
        }

        @Override
        public void packet(S7Data packet) {
            if (mine != generation) {
                return;
            }
            handled = packet;
            layer = MessageRedaction.Layer.COTP;
            try {
                received(Cotp.decode(packet));
            } catch (MalformedMessageException e) {
                undecoded(e);
                fail("a message of the CPU does not decode", e);
            } catch (Throwable t) {
                if (t instanceof RuntimeException e && reports != null) {
                    reports.unexpected(layer, handled, e);
                }
                throw t; // The loop closes the connection.
            }
        }

        @Override
        public void closed(String reason) {
            if (mine != generation) {
                return;
            }
            boolean asked = state == State.COTP;
            state = State.IDLE;
            tcp = null;
            // Before the answer to the connection request, a close is how some CPUs refuse.
            fail(reason, asked ? new ConnectionRefusedException(-1) : new ConnectionClosedException(reason));
        }
    }

    private static S7Data tsap(Tsap t) {
        return new Writer().u16(t.value()).data();
    }

    private void received(Cotp tpdu) {
        switch (tpdu) {
            case Cotp.Connect c -> confirmed(c);
            case Cotp.Disconnect d -> {
                S7Exception failure = state == State.COTP ? new ConnectionRefusedException(d.reason())
                        : new ConnectionClosedException("the CPU ended the connection");
                fail("disconnect request, reason " + d.reason(), failure);
            }
            case Cotp.Data d -> {
                if (joiner == null) {
                    throw new MalformedMessageException("data before the connection confirm");
                }
                S7Data message = joiner.add(d);
                if (message != null) {
                    handled = message;
                    layer = MessageRedaction.Layer.S7;
                    received(Pdu.decode(message));
                }
            }
        }
    }

    private void confirmed(Cotp.Connect c) {
        if (state != State.COTP || !c.confirm()) {
            throw new MalformedMessageException("unexpected connection message");
        }
        if (c.destination() != SOURCE_REFERENCE) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "connection confirm with another reference");
        }
        state = State.SETUP;
        info = new ConnectionInfo(limits.pduLength(), 1, Math.min(c.maxTpdu(), 1 << TPDU));
        joiner = new Cotp.Joiner(limits.pduLength());
        send(new Pending(Pdu.job(new Setup(limits.parallelJobs(), limits.parallelJobs(), limits.pduLength()).encode(),
                S7Data.empty())));
    }

    private void negotiated(Pdu answer) {
        Setup granted = Setup.decode(answer.parameters());
        int jobs = Math.min(granted.calling(), granted.called());
        if (granted.pduLength() > limits.pduLength() || granted.pduLength() < ClientLimits.MIN_PDU_LENGTH) {
            throw new MalformedMessageException("the CPU grants a message length of " + granted.pduLength()
                    + "; see ClientLimits pduLength");
        }
        if (jobs < 1 || jobs > limits.parallelJobs()) {
            // Some servers return the wrong number. One job at a time is always allowed.
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "grant of " + jobs + " parallel jobs");
            jobs = Math.clamp(jobs, 1, limits.parallelJobs());
        }
        info = new ConnectionInfo(granted.pduLength(), jobs, info.tpduSize());
        state = State.READY;
        opening.cancel();
        status.connected(true);
        diagnostics.emit(DiagnosticEvent.Type.CONNECTION_OPENED, peer, "");
        ready.complete(info);
    }

    /**
     * Sends a job when the CPU can take it. Loop thread only, inside {@link #run}.
     *
     * @param job the job, or a user-data request
     * @return the answer: it has the reference and the function of the job; it can hold an error
     */
    public CompletableFuture<Pdu> submit(Pdu job) {
        return inLine(new Pending(job), queue);
    }

    /**
     * Runs a request with several jobs, and lets no other job of this client go between them. It starts when each job that
     * was sent has its answer or its time-out. Loop thread only, inside {@link #run}.
     *
     * @param <T>   the type of the result
     * @param steps gives the jobs to the sender that it gets
     * @return the result of the steps
     */
    public <T> CompletableFuture<T> exclusively(Function<Sender, CompletableFuture<T>> steps) {
        Pending mine = new Pending(null);
        return inLine(mine, queue).thenCompose(started -> steps.apply(job -> turn == mine
                ? inLine(new Pending(job), exclusive)
                : CompletableFuture.failedFuture(new ConnectionClosedException("the connection ended", Delivery.NOT_SENT))))
                .whenComplete((value, failure) -> {
                    if (turn == mine) {
                        turn = null;
                        pump();
                    }
                });
    }

    private CompletableFuture<Pdu> inLine(Pending p, ArrayDeque<Pending> to) {
        if (state != State.READY) {
            p.answer.completeExceptionally(new ConnectionClosedException("the connection ended", Delivery.NOT_SENT));
        } else if (p.job != null && p.job.length() > info.pduLength()) {
            p.answer.completeExceptionally(new IllegalArgumentException("the request is longer than the "
                    + info.pduLength() + " octets that the CPU accepts"));
        } else if (to.size() >= limits.queuedJobs()) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_OVERLOAD, peer, QUEUE_FULL);
            p.answer.completeExceptionally(new OverloadException(QUEUE_FULL));
        } else {
            if (p.job != null) {
                diagnostics.count(DiagnosticEvent.Type.REQUEST);
            }
            p.timer = loop.schedule(limits.requestTimeout(), () -> expire(p));
            to.add(p);
            pump();
        }
        return p.answer;
    }

    private void pump() {
        while (state == State.READY && flying.size() + late.size() < info.parallelJobs()) {
            ArrayDeque<Pending> from = turn == null ? queue : exclusive;
            Pending next = from.peek();
            if (next == null || next.job == null && !flying.isEmpty()) {
                return;
            }
            from.remove();
            if (next.job == null) {
                next.cancelTimer();
                turn = next;
                next.answer.complete(null); // The steps start here.
            } else {
                send(next);
            }
        }
    }

    private void send(Pending p) {
        do {
            reference = reference % 0xFFFF + 1;
        } while (flying.containsKey(reference) || late.contains(reference));
        flying.put(reference, p);
        p.sent = System.nanoTime();
        FramedTcp connection = tcp;
        for (S7Data tpdu : Cotp.split(p.job.withReference(reference).encode(), info.tpduSize())) {
            connection.send(tpdu);
        }
    }

    private void expire(Pending p) {
        diagnostics.emit(DiagnosticEvent.Type.TIMEOUT, peer, "no answer in time");
        S7TimeoutException failure = new S7TimeoutException(
                "the CPU did not answer in time; see ClientLimits requestTimeout");
        if (queue.remove(p) || exclusive.remove(p)) {
            p.answer.completeExceptionally(Failures.with(failure, Delivery.NOT_SENT));
            return;
        }
        int ref = flying.entrySet().stream().filter(e -> e.getValue() == p).findFirst().orElseThrow().getKey();
        flying.remove(ref);
        late.add(ref);
        // A CPU that says nothing, or whose jobs are all late, needs a new connection.
        boolean silent = tcp.lastReceivedNanos() - p.sent < 0;
        if (silent || late.size() >= info.parallelJobs()) {
            fail("no answer in time", new ConnectionClosedException("the connection was closed after a timeout"));
        }
        p.answer.completeExceptionally(failure);
        pump();
    }

    /** The CPU tells its new state. */
    private void transition(Pdu message) {
        if (modes == null) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer,
                    "mode transition without a receiver; see S7Client.Builder onModeTransition");
            return;
        }
        try {
            modes.offer(new ModeTransition(ModeTransitions.decode(message), Instant.now()));
        } catch (MalformedMessageException e) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, e.getMessage()); // It answers no job.
        }
    }

    private void received(Pdu pdu) {
        if (UserData.isModeTransition(pdu)) {
            transition(pdu);
            return;
        }
        if (pdu.type() == Pdu.JOB) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "message that nobody asked for");
            return;
        }
        if (pdu.type() == Pdu.USER_DATA && !solicited(pdu)) {
            return;
        }
        if (late.remove(pdu.reference())) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNMATCHED, peer, "late answer");
            pump();
            return;
        }
        Pending p = flying.get(pdu.reference());
        if (p == null) {
            String detail = "answer that matches no job";
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNMATCHED, peer, reports == null ? detail
                    : reports.report(DiagnosticEvent.Type.SECURITY_UNMATCHED, layer, handled, detail));
            return;
        }
        if (!answers(p.job, pdu)) {
            throw new MalformedMessageException("the answer is for another function than the job");
        }
        if (state == State.SETUP) {
            flying.clear();
            if (pdu.error() != 0) {
                fail("negotiation refused", new S7ErrorException("the negotiation", pdu.error()));
                return;
            }
            negotiated(pdu);
            return;
        }
        flying.remove(pdu.reference());
        p.cancelTimer();
        diagnostics.count(DiagnosticEvent.Type.SUCCESS);
        answered = true;
        backoff.reset();
        p.answer.complete(pdu);
        pump();
    }

    /**
     * Whether user data can answer a job. A CPU also sends user data by itself: such a message goes to its subscription
     * or is dropped, and the connection stays.
     */
    private boolean solicited(Pdu pdu) {
        UserData message;
        try {
            message = UserData.decode(pdu);
        } catch (MalformedMessageException e) {
            if (flying.containsKey(pdu.reference())) {
                throw e; // The answer to a job.
            }
            if (late.contains(pdu.reference())) {
                return true; // A late answer: its content does not matter.
            }
            undecoded(e);
            return false;
        }
        if (message.kind() == UserData.ANSWER) {
            return true;
        }
        if (!subscribed(message)) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "message that nobody asked for");
        }
        return false;
    }

    /** Gives a message to its subscription. A message that does not fit is dropped. */
    private boolean subscribed(UserData message) {
        Subscriber s = subscribers.get(message.sequence());
        if (s == null || message.kind() != UserData.INDICATION || message.group() != Cyclic.GROUP
                || message.subfunction() != Cyclic.CHANGES) {
            return false;
        }
        try {
            s.values(message.data());
            return true;
        } catch (MalformedMessageException e) {
            return false;
        }
    }

    /**
     * Gives the later messages of a subscription to a receiver. Loop thread only, when the CPU has answered.
     *
     * @param id         the identifier that the CPU gave
     * @param subscriber the receiver
     */
    public void subscribe(int id, Subscriber subscriber) {
        subscribers.put(id, subscriber);
    }

    /**
     * Ends the messages for a receiver, if it still has the identifier. Loop thread only.
     *
     * @param id         the identifier
     * @param subscriber the receiver
     * @return {@code true} if the CPU still has the subscription
     */
    public boolean unsubscribe(int id, Subscriber subscriber) {
        return subscribers.remove(id, subscriber);
    }

    private static boolean answers(Pdu job, Pdu answer) {
        if (job.type() == Pdu.USER_DATA) {
            if (answer.type() != Pdu.USER_DATA) {
                return answer.error() != 0;
            }
            UserData q = UserData.decode(job);
            UserData a = UserData.decode(answer);
            return q.group() == a.group() && q.subfunction() == a.subfunction();
        }
        return answer.type() != Pdu.USER_DATA && (answer.error() != 0 || answer.function() == job.function());
    }

    /** Ends the connection after a failure. If the CPU never answered on it, the next one waits. */
    private void fail(String reason, S7Exception failure) {
        boolean opened = state == State.READY;
        long wait = answered ? 0 : backoff.failed(failure);
        if (!opened || wait > 0) {
            diagnostics.emit(DiagnosticEvent.Type.NETWORK_ERROR, peer, wait == 0 ? reason : reason + "; next attempt in "
                    + wait + " ms, see S7Client.Builder reconnectDelay");
        }
        end(reason, failure);
    }

    /** Ends the connection. The jobs fail; the next request opens a new connection. */
    private void end(String reason, S7Exception failure) {
        status.connected(false);
        boolean wasReady = state == State.READY;
        FramedTcp old = tcp;
        generation++;
        state = State.IDLE;
        tcp = null;
        joiner = null;
        CompletableFuture<ConnectionInfo> waiting = ready;
        ready = null;
        if (opening != null) {
            opening.cancel();
        }
        if (old != null) {
            old.close(reason);
        }
        if (wasReady) {
            diagnostics.emit(DiagnosticEvent.Type.CONNECTION_CLOSED, peer, reason);
        }
        List<Subscriber> lost = new ArrayList<>(subscribers.values());
        subscribers.clear();
        List<Pending> sent = new ArrayList<>(flying.values());
        List<Pending> queued = new ArrayList<>(exclusive);
        queued.addAll(queue);
        exclusive.clear();
        turn = null;
        flying.clear();
        late.clear();
        queue.clear();
        end(sent, Failures.with(failure, Delivery.UNKNOWN));
        S7Exception notSent = Failures.with(failure, Delivery.NOT_SENT);
        end(queued, notSent);
        if (waiting != null) {
            waiting.completeExceptionally(notSent);
        }
        lost.forEach(s -> s.lost(failure));
    }

    private static void end(List<Pending> jobs, S7Exception failure) {
        for (Pending p : jobs) {
            p.cancelTimer();
            p.answer.completeExceptionally(failure);
        }
    }

    /**
     * Corrects the failure of a later message of one request: an earlier message left, so the request is not "not sent".
     *
     * @param <T>    the type of the result
     * @param answer the answer to the later message
     * @return the same answer
     */
    public static <T> CompletableFuture<T> later(CompletableFuture<T> answer) {
        return answer.exceptionallyCompose(failure -> {
            Throwable cause = Core.cause(failure);
            return CompletableFuture.failedFuture(cause instanceof S7Exception e && e.delivery() == Delivery.NOT_SENT
                    ? Failures.with(e, Delivery.UNKNOWN) : cause);
        });
    }

    /** Ends the connection. The next request opens another one at once. Loop thread only. */
    public void disconnect() {
        backoff.reset();
        if (state != State.IDLE) {
            end("ended by the application", new ConnectionClosedException("the application ended the connection"));
        }
    }

    /** Ends the session for good. Loop thread only. */
    public void close() {
        status.close();
        end("the client is closed", new ConnectionClosedException("the client is closed", Delivery.NOT_SENT));
    }
}

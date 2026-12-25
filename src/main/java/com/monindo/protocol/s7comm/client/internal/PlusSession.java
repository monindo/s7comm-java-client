package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7CertificateException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PasswordException;
import com.monindo.protocol.s7comm.S7PlusErrorException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.SessionSecurity;
import com.monindo.protocol.s7comm.client.AddressResolver;
import com.monindo.protocol.s7comm.client.plus.PlusLimits;
import com.monindo.protocol.s7comm.codec.Cotp;
import com.monindo.protocol.s7comm.codec.Reader;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.plus.CpuKey;
import com.monindo.protocol.s7comm.plus.FrameTags;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.Legitimation;
import com.monindo.protocol.s7comm.plus.Notification;
import com.monindo.protocol.s7comm.plus.PlusFrames;
import com.monindo.protocol.s7comm.plus.PlusMessage;
import com.monindo.protocol.s7comm.plus.PlusObject;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import com.monindo.protocol.s7comm.plus.SessionKeys;
import com.monindo.protocol.s7comm.plus.SystemEvent;
import com.monindo.protocol.s7comm.plus.Vlq;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.support.Failures;
import com.monindo.protocol.s7comm.transport.EventLoop;
import com.monindo.protocol.s7comm.transport.FramedTcp;
import com.monindo.protocol.s7comm.transport.TlsTunnel;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

/**
 * The S7comm-plus connection to one CPU: TCP, COTP, TLS or a session key, and the session. It connects when a request waits and keeps the
 * connection until a failure. All state is confined to the loop thread, and the stages that it returns complete there.
 */
public final class PlusSession {

    private static final int SOURCE_REFERENCE = 1;
    private static final int PACKET_OVERHEAD = 64;
    private static final int LONGEST_TPDU = 65_531;
    private static final int PENDING_SEND = 1 << 20;
    private static final Duration PARTIAL = Duration.ofSeconds(10);
    private static final int STALE_ANSWERS = 16;
    private static final int FULL_ACCESS = 1;
    /** The part of the time for a connection that TLS gets, if there is another way. */
    private static final int TRY_TLS = 3;
    private static final String CLIENT_CLOSED = "the client is closed";
    private static final String QUEUE_FULL = "too many requests wait; see PlusLimits queuedRequests";
    private static final String NO_TLS = "the CPU does not offer S7comm-plus over TLS; older firmware needs"
            + " S7PlusClient.Builder weakestSecurity(SESSION_KEY)";
    private static final String NO_USERS = "the password was not sent: this firmware has no user names; set the password"
            + " alone";
    private static final int PREAUTHORIZED = 17;
    private static final int DENIED = -100;
    private static final int WRONG_USER = 21;
    private static final int WRONG_PASSWORD = 22;
    /** The most octets of a request in one frame with a tag. */
    private static final int LONGEST_FRAME = 60_000;
    private static final Pattern KEY_NAME = Pattern.compile("[0-9A-F]{2}:[0-9A-F]{16}");

    private enum State { IDLE, RESOLVE, TCP, COTP, SSL, TLS, SESSION, KEY, READY }

    /** The way to talk to this CPU. */
    private enum Route {
        /** TLS, and the other way if the CPU has no TLS and the settings permit it. */
        UNKNOWN,
        /** TLS. It worked once, so nothing weaker is good enough any more. */
        TLS,
        /** Without TLS. */
        CLEAR
    }

    /**
     * What a session is made of.
     *
     * @param host    the name or address of the CPU
     * @param port    its port
     * @param resolver gives the address of each connection
     * @param called  the name that the client asks for
     * @param tls     makes an engine for each connection
     * @param user    the user name, or an empty text
     * @param secret  gives a copy of the password, or {@code null} without a password
     * @param limits  the bounds
     * @param weakest the weakest protection that is good enough
     * @param keys    public keys of CPUs, besides the known ones
     * @param renewal how long a session key is used
     * @param reconnect the delay after a failed connection
     */
    public record Settings(String host, int port, AddressResolver resolver, String called, Supplier<SSLEngine> tls, String user,
            Supplier<char[]> secret, PlusLimits limits, SessionSecurity weakest, List<CpuKey> keys, Duration renewal,
            Delay reconnect) {

        /** Copies the list. */
        public Settings {
            keys = List.copyOf(keys);
        }
    }

    /**
     * How long no request connects after a failed connection.
     *
     * @param first   the time after the first failure
     * @param longest the bound of this time; it doubles with each failure
     * @param jitter  the largest random part to add, as a part of the delay
     */
    public record Delay(Duration first, Duration longest, double jitter) {
    }

    /**
     * What is known about an open session.
     *
     * @param device      the device text
     * @param project     {@code false} if the CPU tells that it has no project
     * @param protection  the protection level in force, or -1 if the CPU does not tell it
     * @param security    what protects the messages
     * @param protocol    the version of TLS, or an empty text
     * @param certificate the certificate of the CPU, or {@code null} without TLS
     */
    public record Info(String device, boolean project, int protection, SessionSecurity security, String protocol,
            X509Certificate certificate) {
    }

    /** What the CPU told when it created the session. */
    private record Opening(Info info, PlusValue version, S7Data challenge, String keyName, int code) {
    }

    /** Receives what the CPU sends for one subscription. Loop thread only. */
    public interface Subscriber {

        /**
         * New values.
         *
         * @param values the message
         */
        void values(Notification values);

        /**
         * The connection ended, and the subscription with it.
         *
         * @param failure the reason
         */
        void lost(S7Exception failure);
    }

    /** A request that waits to be sent or answered. */
    private static final class Pending {
        final int version;
        final int flags;
        final PlusRequests.Body body;
        final boolean numbered;
        final Duration timeout;
        final CompletableFuture<S7Data> answer = new CompletableFuture<>();
        EventLoop.Timer timer;
        int sequence;

        Pending(int version, int flags, PlusRequests.Body body, boolean numbered, Duration timeout) {
            this.version = version;
            this.flags = flags;
            this.body = body;
            this.numbered = numbered;
            this.timeout = timeout;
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
    private final Settings settings;
    private final PlusLimits limits;
    private final String peer;
    private final ArrayDeque<Pending> queue = new ArrayDeque<>();
    private final Map<Long, Subscriber> subscribers = new HashMap<>();
    /** Notifications of a subscription whose number is not known yet. */
    private final List<PlusMessage> early = new ArrayList<>();
    private State state = State.IDLE;
    private FramedTcp tcp;
    private Cotp.Joiner joiner;
    private int maxTpdu;
    private TlsTunnel tls;
    private PlusFrames.Joiner frames;
    private EventLoop.Timer opening;
    private Pending flying;
    private int stale;
    private int sequence;
    private long session;
    private long container;
    private long readCounter;
    private long writeCounter;
    private S7Data secret;
    private Info info;
    private CompletableFuture<Info> ready;
    private int generation;
    private final Backoff backoff;
    private final SessionStatus status = new SessionStatus();
    /** The resolver of the application runs. */
    private boolean resolving;
    /** The CPU answered a request of the application on this connection. */
    private boolean answered;
    private int subscriptions;
    private Route route = Route.UNKNOWN;
    /** The public key of the CPU, in a session with a session key. */
    private CpuKey cpuKey;
    /** The key that this CPU accepted before. */
    private CpuKey provenKey;
    /** How many of the possible keys the CPU refused. */
    private int refusedKeys;
    private S7Data sessionKey;
    /** Early firmware of the S7-1200 names no key, and takes what is in the box as the session key. */
    private boolean plainBox;
    private EventLoop.Timer renewal;
    private boolean renewalDue;
    private boolean renewing;
    private boolean noRenewal;
    /** Credits that wait for the end of a renewal. */
    private final List<Pending> postponed = new ArrayList<>();
    /** The last failure that the diagnostics already have. */
    private MalformedMessageException reported;
    /** Why the CPU refused the password: the client does not send it again. */
    private S7Exception refusedPassword;

    /**
     * A session that is not connected yet.
     *
     * @param core     what the client shares
     * @param settings what it is made of
     */
    public PlusSession(Core core, Settings settings) {
        this.core = core;
        this.loop = core.loop();
        this.diagnostics = core.diagnostics();
        this.settings = settings;
        this.limits = settings.limits();
        this.peer = settings.host() + ":" + settings.port();
        Delay d = settings.reconnect();
        this.backoff = new Backoff(d.first(), d.longest(), d.jitter(), "S7PlusClient.Builder reconnectDelay");
    }

    /**
     * Runs a request on the loop thread, when the session is open.
     *
     * @param <T>     the type of the result
     * @param request the request
     * @return the result; it completes on the loop thread
     */
    public <T> CompletableFuture<T> run(Function<Info, CompletableFuture<T>> request) {
        return run(request, false);
    }

    /**
     * Opens the session, also during the delay after a failure.
     *
     * @return what is known about the session
     */
    public CompletableFuture<Info> connectNow() {
        return run(CompletableFuture::completedFuture, true);
    }

    /** {@return {@code true} while requests can go to the CPU} */
    public boolean isConnected() {
        return status.connected();
    }

    /** {@return what is known about the session that is open; loop thread only} */
    public Info info() {
        return info;
    }

    /** {@return a number for the next subscription, 1 to 255; loop thread only} */
    public int nextSubscription() {
        subscriptions = subscriptions % 255 + 1;
        return subscriptions;
    }

    private <T> CompletableFuture<T> run(Function<Info, CompletableFuture<T>> request, boolean now) {
        CompletableFuture<T> result = new CompletableFuture<>();
        try {
            loop.execute(() -> open(now).thenCompose(request).whenComplete((value, failure) -> {
                if (failure == null) {
                    result.complete(value);
                } else {
                    Throwable cause = Core.cause(failure);
                    undecoded(cause);
                    result.completeExceptionally(cause);
                }
            }));
        } catch (RejectedExecutionException e) {
            result.completeExceptionally(new ConnectionClosedException(CLIENT_CLOSED, Delivery.NOT_SENT));
        }
        return result;
    }

    /**
     * Tells that an answer does not decode, unless that is known already. Loop thread only.
     *
     * @param cause the failure of a request
     */
    void undecoded(Throwable cause) {
        if (cause instanceof MalformedMessageException e && e != reported
                && (e.getCause() == null || e.getCause() != reported)) {
            reported = e;
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_MALFORMED, peer, e.getMessage());
        }
    }

    /** {@return a number that changes with each connection} */
    public int generation() {
        return generation;
    }

    /** {@return the container of the subscriptions of the open session} */
    public long container() {
        return container;
    }

    /** {@return the number of the open session} */
    public long number() {
        return session;
    }

    private CompletableFuture<Info> open(boolean now) {
        if (status.closed()) {
            return CompletableFuture.failedFuture(new ConnectionClosedException(CLIENT_CLOSED, Delivery.NOT_SENT));
        }
        if (refusedPassword != null) {
            return CompletableFuture.failedFuture(Failures.with(refusedPassword, Delivery.NOT_SENT));
        }
        if (ready != null) {
            return ready;
        }
        Optional<S7Exception> refusal = now ? Optional.empty() : backoff.refusal();
        if (refusal.isPresent()) {
            return CompletableFuture.failedFuture(refusal.get());
        }
        ready = new CompletableFuture<>();
        CompletableFuture<Info> mine = ready;
        connect();
        return mine;
    }

    private boolean mayFallBack() {
        return route == Route.UNKNOWN && settings.weakest() != SessionSecurity.TLS;
    }

    private void connect() {
        state = State.RESOLVE;
        answered = false;
        Duration most = mayFallBack() ? limits.connectTimeout().dividedBy(TRY_TLS) : limits.connectTimeout();
        opening = loop.schedule(most, () -> fail("the session was not open in time",
                new S7TimeoutException("the session with the CPU was not open in time; see PlusLimits connectTimeout")));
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
            tcp = FramedTcp.connect(loop, address,
                    new FramedTcp.Bounds(LONGEST_TPDU + PACKET_OVERHEAD, PENDING_SEND, PARTIAL), new Receiver());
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
                tcp.send(new Cotp.Connect(false, 0, SOURCE_REFERENCE, Cotp.TPDU_1024, new Writer().u16(0x0600).data(),
                        new Writer().text(settings.called()).data()).encode());
            }
        }

        @Override
        public void packet(S7Data packet) {
            if (mine != generation) {
                return;
            }
            try {
                received(Cotp.decode(packet));
            } catch (MalformedMessageException e) {
                reported = e;
                diagnostics.emit(DiagnosticEvent.Type.SECURITY_MALFORMED, peer, e.getMessage());
                fail("a message of the CPU does not decode", state == State.SSL ? new S7Exception(NO_TLS, e) : e);
            } catch (SSLException e) {
                secureFailure(e);
            }
        }

        @Override
        public void closed(String reason) {
            if (mine != generation) {
                return;
            }
            tcp = null;
            S7Exception failure = switch (state) {
                case COTP -> new ConnectionRefusedException(-1);
                case SSL, TLS -> new S7Exception(NO_TLS);
                default -> new ConnectionClosedException(reason);
            };
            fail(reason, failure);
        }
    }

    private void secureFailure(SSLException e) {
        UntrustedCertificate refused = null;
        for (Throwable t = e; t != null && refused == null; t = t.getCause()) {
            refused = t instanceof UntrustedCertificate u ? u : null;
        }
        String why = refused != null ? refused.getMessage() : e.getMessage();
        diagnostics.emit(refused != null ? DiagnosticEvent.Type.SECURITY_REFUSED : DiagnosticEvent.Type.NETWORK_ERROR, peer,
                "TLS failed: " + why);
        if (refused != null) {
            fail("TLS failed", refused.failure());
        } else {
            fail("TLS failed", state == State.READY ? new ConnectionClosedException("the TLS session ended: " + why)
                    : new S7Exception("no TLS session with the CPU: " + why, e));
        }
    }

    private void received(Cotp tpdu) throws SSLException {
        switch (tpdu) {
            case Cotp.Connect c -> confirmed(c);
            case Cotp.Disconnect d -> fail("disconnect request, reason " + d.reason(), state == State.COTP
                    ? new ConnectionRefusedException(d.reason())
                    : new ConnectionClosedException("the CPU ended the connection"));
            case Cotp.Data d -> {
                if (joiner == null) {
                    throw new MalformedMessageException("data before the connection confirm");
                }
                S7Data octets = joiner.add(d);
                if (octets != null) {
                    octets(octets);
                }
            }
        }
    }

    private void confirmed(Cotp.Connect c) {
        if (state != State.COTP || !c.confirm()) {
            throw new MalformedMessageException("unexpected connection message");
        }
        maxTpdu = Math.min(c.maxTpdu(), 1 << Cotp.TPDU_1024);
        joiner = new Cotp.Joiner(limits.answerOctets());
        frames = new PlusFrames.Joiner(limits.answerOctets());
        if (route == Route.CLEAR) {
            login();
            return;
        }
        state = State.SSL;
        int mine = generation;
        send(new Pending(PlusFrames.V1, PlusMessage.FLAGS_FIRST, PlusRequests.initSsl(), false, limits.connectTimeout()))
                .whenComplete((body, failure) -> {
                    if (mine != generation) {
                        return;
                    }
                    if (failure != null) {
                        fail("no TLS", new S7Exception(NO_TLS, Core.cause(failure)));
                    } else {
                        secure();
                    }
                });
    }

    private void secure() {
        state = State.TLS;
        frames = new PlusFrames.Joiner(limits.answerOctets());
        tls = new TlsTunnel(settings.tls(), this::sendOctets, this::login);
        try {
            tls.start();
        } catch (SSLException e) {
            secureFailure(e);
        }
    }

    private void octets(S7Data octets) throws SSLException {
        int mine = generation;
        S7Data clear = tls == null ? octets : tls.receive(octets);
        if (mine != generation) {
            return;
        }
        for (PlusFrames.Message m : frames.add(clear)) {
            if (mine != generation) {
                return; // An earlier message ended the connection.
            }
            message(m);
        }
    }

    private void sendOctets(S7Data octets) {
        FramedTcp connection = tcp;
        if (connection == null) {
            return; // It ended while TLS was at work.
        }
        for (S7Data tpdu : Cotp.split(octets, maxTpdu)) {
            connection.send(tpdu);
        }
    }

    /** Creates the session. TLS is up, or not used. */
    private void login() {
        state = State.SESSION;
        session = Ids.NO_SESSION;
        PlusRequests.Body create = PlusRequests.createSession("s7comm-java");
        int mine = generation;
        send(new Pending(PlusFrames.V1, PlusMessage.FLAGS_CREATE, create, false, limits.connectTimeout()))
                .thenCompose(body -> {
                    Opening o = created(body);
                    return switch (o.info.security) {
                        case SESSION_KEY -> keyed(o);
                        default -> unprotected(o, o.info);
                    };
                })
                .whenComplete((opened, failure) -> {
                    if (mine != generation) {
                        return;
                    }
                    if (failure != null) {
                        fail("no session", Core.cause(failure) instanceof S7Exception e ? e
                                : new S7Exception("the session cannot be opened", Core.cause(failure)));
                        return;
                    }
                    info = opened;
                    state = State.READY;
                    opening.cancel();
                    status.connected(true);
                    route = tls == null ? Route.CLEAR : Route.TLS;
                    provenKey = cpuKey;
                    scheduleRenewal();
                    diagnostics.emit(DiagnosticEvent.Type.CONNECTION_OPENED, peer, switch (info.security) {
                        case TLS -> "";
                        case SESSION_KEY -> "without TLS: everybody on the network can read the values";
                        case NONE -> "without any protection";
                    });
                    ready.complete(info);
                    pump();
                });
    }

    private Opening created(S7Data body) {
        PlusRequests.Created c = PlusRequests.created(body, true);
        Map<Long, PlusValue> attributes = new HashMap<>();
        for (PlusObject o : c.objects()) {
            o.attributes().forEach(attributes::putIfAbsent);
        }
        PlusValue version = attributes.get(Ids.SESSION_VERSION);
        if (version == null) {
            c.result().check("the session");
        }
        if (version == null || c.ids().isEmpty()) {
            throw new MalformedMessageException("the CPU opened a session without its description");
        }
        session = c.ids().get(0);
        container = c.ids().size() > 1 ? c.ids().get(1) : 0;
        readCounter = 0;
        writeCounter = 0;
        Map<Long, PlusValue> members = version.type() == PlusValue.STRUCT ? version.asStruct().members() : Map.of();
        String device = members.containsKey(Ids.DEVICE_TEXT) ? members.get(Ids.DEVICE_TEXT).asText() : "";
        PlusValue project = members.get(Ids.PROJECT_VERSION);
        boolean loaded = project == null || project.asNumber() != 0;
        if (tls != null) {
            return new Opening(new Info(Diagnostics.sanitize(device), loaded, -1, SessionSecurity.TLS,
                    tls.session().getProtocol(), certificate()), version, S7Data.empty(), "", c.result().code());
        }
        PlusValue asked = attributes.get(Ids.CHALLENGE);
        S7Data challenge = asked == null ? S7Data.empty() : asked.asOctets();
        PlusValue name = attributes.get(Ids.NAME);
        SessionSecurity security = challenge.length() == Legitimation.CHALLENGE ? SessionSecurity.SESSION_KEY
                : SessionSecurity.NONE;
        if (!security.satisfies(settings.weakest())) {
            throw new S7Exception("the CPU offers a session without any protection; to accept it, see"
                    + " S7PlusClient.Builder weakestSecurity(NONE)");
        }
        return new Opening(new Info(Diagnostics.sanitize(device), loaded, -1, security, "", null), version, challenge,
                name == null ? "" : name.asText().strip(), c.result().code());
    }

    private CompletableFuture<Void> firstWrite(PlusRequests.Body body) {
        return send(new Pending(PlusFrames.V2, PlusMessage.FLAGS, body, false, limits.connectTimeout())).thenApply(answer -> {
            PlusRequests.Items i = PlusRequests.items(answer, false);
            i.result().check("the setup of the session");
            if (!i.errors().isEmpty()) {
                i.errors().values().iterator().next().check("the setup of the session");
            }
            return null;
        });
    }

    /** Continues without a session key: over TLS, or without any protection. */
    private CompletableFuture<Info> unprotected(Opening o, Info info) {
        PlusRequests.Body body = PlusRequests.setup(session, o.version);
        return firstWrite(info.security == SessionSecurity.TLS ? body : body.old()).thenCompose(x -> protection(info))
                .thenCompose(this::legitimate);
    }

    // A session with a session key.

    /** The public keys that this CPU can have, the most probable one first; none if they are not known. */
    private List<CpuKey> candidates(Opening o) {
        if (provenKey != null) {
            return List.of(provenKey);
        }
        if (KEY_NAME.matcher(o.keyName).matches()) {
            CpuKey key = CpuKey.find(o.keyName, settings.keys());
            return key == null ? List.of() : List.of(key);
        }
        int family = o.keyName.matches("0[013]") ? Integer.parseInt(o.keyName) : CpuKey.family(o.info.device);
        return family < 0 ? List.of() : CpuKey.candidates(family, settings.keys());
    }

    private CompletableFuture<Info> keyed(Opening o) {
        List<CpuKey> keys = candidates(o);
        if (keys.isEmpty() && settings.weakest() == SessionSecurity.NONE) {
            Info i = o.info;
            return unprotected(o, new Info(i.device, i.project, i.protection, SessionSecurity.NONE, "", null));
        }
        if (keys.isEmpty()) {
            throw new S7Exception((o.keyName.length() > 2 ? "the public key " + Diagnostics.sanitize(o.keyName)
                    + " of the CPU is not known" : "the CPU does not tell which public key it has")
                    + "; see S7PlusClient.Builder cpuPublicKey");
        }
        if (refusedKeys >= keys.size()) {
            throw new S7Exception("the CPU refused every known public key; see S7PlusClient.Builder cpuPublicKey");
        }
        CpuKey key = keys.get(refusedKeys);
        plainBox = o.keyName.isEmpty() && key.family() == CpuKey.S7_1200;
        SessionKeys.Sealed sealed = SessionKeys.seal(key, o.challenge, plainBox);
        PlusRequests.Body body = PlusRequests.setup(session, o.version, SessionKeys.structure(key, sealed), key.family());
        state = State.KEY;
        return firstWrite(plainBox ? body : body.old()).thenCompose(x -> {
            state = State.SESSION;
            cpuKey = key;
            sessionKey = sealed.key();
            return key.family() == CpuKey.S7_1500 ? activate() : CompletableFuture.completedFuture(null);
        }).thenCompose(x -> sealedPassword(o)).thenCompose(sent -> {
            if (key.family() == CpuKey.S7_1200) {
                readCounter++;
                writeCounter += sent ? 0 : 1;
            }
            return protection(o.info);
        });
    }

    /** Continues after a refusal by the CPU, and fails after anything else. */
    private static <T> T unlessRefused(Throwable failure, T value) {
        if (failure != null && !(Core.cause(failure) instanceof S7PlusErrorException)) {
            throw new CompletionException(Core.cause(failure));
        }
        return value;
    }

    private CompletableFuture<Void> activate() {
        int next = nextSequence();
        writeCounter = next;
        return numbered(PlusRequests.activate(session, next)).handle((body, failure) -> unlessRefused(failure, null));
    }

    /** Sends the password, if there is one and the CPU wants it. */
    private CompletableFuture<Boolean> sealedPassword(Opening o) {
        if (settings.secret() == null || o.code == PREAUTHORIZED) {
            return CompletableFuture.completedFuture(false);
        }
        if (!settings.user().isEmpty()) {
            throw notSent(S7PasswordException.Reason.NO_USERS_IN_FIRMWARE, NO_USERS);
        }
        return numbered(cpuKey.family() == CpuKey.S7_1200 ? PlusRequests.oldChallenge(session, nextSequence())
                : PlusRequests.attribute(session, Ids.CHALLENGE)).thenCompose(body -> {
                    S7Data challenge = challenge(body);
                    char[] password = settings.secret().get();
                    try {
                        return numbered(PlusRequests.sealedPassword(session,
                                SessionKeys.password(cpuKey, password, challenge, sessionKey)));
                    } finally {
                        java.util.Arrays.fill(password, '\0');
                    }
                }).thenApply(body -> {
                    ReturnValue result = new ReturnValue(Vlq.u64(new Reader(body)));
                    int code = Math.abs(result.code());
                    if (result.failed() || code == WRONG_USER || code == WRONG_PASSWORD) {
                        throw refused(S7PasswordException.Reason.WRONG,
                                new S7PlusErrorException("the password", result.bits()).getMessage());
                    }
                    return true;
                });
    }

    private static S7Data challenge(S7Data body) {
        S7Data challenge = PlusRequests.attributeAnswer(body, "the challenge").asOctets();
        if (challenge.length() != Legitimation.CHALLENGE) {
            throw new MalformedMessageException("challenge of a wrong length");
        }
        return challenge;
    }

    private void scheduleRenewal() {
        if (sessionKey != null && !noRenewal && cpuKey.family() != CpuKey.SIMULATOR) {
            renewal = loop.schedule(settings.renewal(), () -> {
                renewalDue = true;
                pump();
            });
        }
    }

    /** Changes the session key: the CPU ends a session that keeps its key for an hour. No other request is on its way. */
    private void renew() {
        renewalDue = false;
        renewing = true;
        int mine = generation;
        numbered(PlusRequests.attribute(session, Ids.CHALLENGE)).thenCompose(body -> {
            SessionKeys.Sealed sealed = SessionKeys.seal(cpuKey, challenge(body), plainBox);
            return numbered(PlusRequests.setAttribute(session, Ids.SECURITY, SessionKeys.structure(cpuKey, sealed)))
                    .thenAccept(answer -> {
                        new ReturnValue(Vlq.u64(new Reader(answer))).check("the new session key");
                        sessionKey = sealed.key();
                    });
        }).whenComplete((x, failure) -> {
            if (mine != generation) {
                return; // The connection ended: fail() did the rest.
            }
            if (failure != null && !(Core.cause(failure) instanceof S7PlusErrorException)) {
                fail("the session key cannot be renewed", Core.cause(failure) instanceof S7Exception e ? e
                        : new S7Exception("the session key cannot be renewed", Core.cause(failure)));
                return;
            }
            renewing = false;
            noRenewal = failure != null;
            scheduleRenewal();
            List<Pending> credits = List.copyOf(postponed);
            postponed.clear();
            credits.forEach(this::transmit);
        });
    }

    private X509Certificate certificate() {
        try {
            return (X509Certificate) tls.session().getPeerCertificates()[0];
        } catch (SSLException e) {
            throw new IllegalStateException(e);
        }
    }

    private CompletableFuture<S7Data> numbered(PlusRequests.Body body) {
        return send(request(body, PlusMessage.FLAGS, true, limits.requestTimeout()));
    }

    /** A request of an open session, in the form that its protection needs. */
    private Pending request(PlusRequests.Body body, int flags, boolean numbered, Duration timeout) {
        if (tls != null) {
            return new Pending(PlusFrames.V2, flags, body, numbered, timeout);
        }
        return sessionKey != null ? new Pending(PlusFrames.V3, flags, body, numbered, timeout)
                : new Pending(PlusFrames.V1, flags, body.old(), false, timeout);
    }

    private CompletableFuture<Info> protection(Info before) {
        return numbered(PlusRequests.attribute(session, Ids.PROTECTION)).handle((body, failure) -> {
            int level = -1;
            unlessRefused(failure, null);
            if (failure == null) {
                try {
                    level = (int) PlusRequests.attributeAnswer(body, "the protection level").asNumber();
                } catch (S7PlusErrorException | MalformedMessageException e) {
                    // An error, or a value that is not a level. Without a password to send, the session works.
                    diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "the CPU does not tell its protection");
                }
            }
            return new Info(before.device, before.project, level, before.security, before.protocol, before.certificate);
        });
    }

    private CompletableFuture<Info> legitimate(Info before) {
        if (settings.secret() == null || before.protection >= 0 && before.protection <= FULL_ACCESS) {
            return CompletableFuture.completedFuture(before);
        }
        if (before.protection < 0) {
            throw notSent(S7PasswordException.Reason.LEVEL_UNKNOWN, "the password was not sent: the CPU does not tell its protection level");
        }
        if (before.security == SessionSecurity.NONE) {
            throw notSent(S7PasswordException.Reason.NOT_PROTECTED, "the password was not sent: everybody on the network could use it");
        }
        Legitimation.Form form = Legitimation.form(before.device);
        if (form == Legitimation.Form.NONE) {
            throw notSent(S7PasswordException.Reason.FORM_UNKNOWN, "the password was not sent: the firmware of the CPU has no known password form");
        }
        if (form == Legitimation.Form.LEGACY && !settings.user().isEmpty()) {
            throw notSent(S7PasswordException.Reason.NO_USERS_IN_FIRMWARE, NO_USERS);
        }
        if (form == Legitimation.Form.NEW && secret == null) {
            secret = tls.export(Legitimation.LABEL, Legitimation.SECRET);
            if (secret == null) {
                throw notSent(S7PasswordException.Reason.NEEDS_JAVA_25, "the password was not sent: this firmware needs a function of TLS that came with"
                        + " Java 25; run the application on Java 25 or later");
            }
        }
        return numbered(PlusRequests.attribute(session, Ids.CHALLENGE))
                .thenCompose(body -> numbered(answer(form, challenge(body))))
                .thenCompose(body -> {
                    ReturnValue result = new ReturnValue(Vlq.u64(new Reader(body)));
                    if (result.failed()) {
                        throw refused(S7PasswordException.Reason.WRONG,
                                new S7PlusErrorException("the password", result.bits()).getMessage());
                    }
                    return protection(before);
                })
                .thenApply(after -> {
                    if (after.protection < 0 || after.protection >= before.protection) {
                        throw refused(S7PasswordException.Reason.LEVEL_TOO_LOW, "the password changes nothing: the protection level stays " + before.protection);
                    }
                    return after;
                });
    }

    private static S7PasswordException notSent(S7PasswordException.Reason reason, String message) {
        return new S7PasswordException(reason, message, Delivery.NOT_SENT);
    }

    private S7Exception refused(S7PasswordException.Reason reason, String why) {
        refusedPassword = new S7PasswordException(reason, why + ". The client does not send it again: make a new client with"
                + " the right password", Delivery.NOT_SENT);
        return refusedPassword;
    }

    private PlusRequests.Body answer(Legitimation.Form form, S7Data challenge) {
        char[] password = settings.secret().get();
        try {
            if (form == Legitimation.Form.LEGACY) {
                return PlusRequests.setAttribute(session, Ids.LEGACY_ANSWER,
                        PlusValue.octets(Legitimation.legacy(password, challenge)));
            }
            S7Data key = secret;
            secret = Legitimation.next(key);
            return PlusRequests.setAttribute(session, Ids.NEW_ANSWER,
                    PlusValue.blob(Legitimation.encrypted(settings.user(), password, challenge, key)));
        } finally {
            java.util.Arrays.fill(password, '\0');
        }
    }

    /**
     * Sends a request before those that wait. In the action that handles an answer, no other request of this client goes between
     * the two. Loop thread only, inside {@link #run}.
     *
     * @param body the request
     * @return the body of the answer
     */
    public CompletableFuture<S7Data> submitNext(PlusRequests.Body body) {
        Pending p = request(body, PlusMessage.FLAGS, true, limits.requestTimeout());
        if (state != State.READY) {
            return CompletableFuture.failedFuture(new ConnectionClosedException("the connection ended", Delivery.NOT_SENT));
        }
        queue.addFirst(p);
        pump();
        return p.answer;
    }

    /**
     * Gives the typed failure when a CPU refuses an access because of its protection level. Loop thread only.
     *
     * @param failure what the CPU answered
     * @return the failure for the application
     */
    public S7Exception access(S7Exception failure) {
        if (!(failure instanceof S7PlusErrorException e) || e.code() != DENIED || info == null
                || info.protection() <= FULL_ACCESS) {
            return failure;
        }
        boolean none = settings.secret() == null;
        S7PasswordException typed = new S7PasswordException(none ? S7PasswordException.Reason.MISSING
                : S7PasswordException.Reason.LEVEL_TOO_LOW, failure.getMessage() + (none
                        ? "; see S7PlusClient.Builder password" : "; the password does not give this access"), failure.delivery());
        typed.initCause(failure);
        return typed;
    }

    /**
     * Sends a request when the earlier ones are answered. Loop thread only, inside {@link #run}.
     *
     * @param body the request
     * @return the body of the answer
     */
    public CompletableFuture<S7Data> submit(PlusRequests.Body body) {
        Duration timeout = body.function() == Ids.EXPLORE ? limits.browseTimeout() : limits.requestTimeout();
        return submit(request(body, PlusMessage.FLAGS, true, timeout));
    }

    private CompletableFuture<S7Data> submit(Pending p) {
        if (state != State.READY) {
            p.answer.completeExceptionally(new ConnectionClosedException("the connection ended", Delivery.NOT_SENT));
        } else if (queue.size() >= limits.queuedRequests()) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_OVERLOAD, peer, QUEUE_FULL);
            p.answer.completeExceptionally(new OverloadException(QUEUE_FULL));
        } else {
            queue.add(p);
            pump();
        }
        return p.answer;
    }

    /**
     * Gives a subscription more credit. The CPU does not answer. Loop thread only.
     *
     * @param subscription its number
     * @param credit       the new credit
     */
    public void credit(long subscription, int credit) {
        if (state == State.READY) {
            Pending p = request(PlusRequests.setAttribute(subscription, Ids.CREDIT, PlusValue.number(PlusValue.INT, credit)),
                    PlusMessage.FLAGS_SILENT, true, limits.requestTimeout());
            if (renewing) {
                postponed.add(p);
            } else {
                transmit(p);
            }
        }
    }

    private void pump() {
        if (state == State.READY && flying == null && renewalDue) {
            renew();
        }
        while (state == State.READY && flying == null && !renewing && !queue.isEmpty()) {
            send(queue.poll());
        }
    }

    private CompletableFuture<S7Data> send(Pending p) {
        flying = p;
        stale = 0;
        p.timer = loop.schedule(p.timeout, () -> {
            diagnostics.emit(DiagnosticEvent.Type.TIMEOUT, peer, "no answer in time");
            // The answer can still arrive in parts: only a new connection is sure.
            fail("no answer in time", new S7TimeoutException("the CPU did not answer in time; see PlusLimits "
                    + (p.body.function() == Ids.EXPLORE ? "browseTimeout" : "requestTimeout")));
        });
        diagnostics.count(DiagnosticEvent.Type.REQUEST);
        transmit(p);
        return p.answer;
    }

    private int nextSequence() {
        return sequence % 0xFFFF + 1;
    }

    private void transmit(Pending p) {
        sequence = nextSequence();
        p.sequence = sequence;
        long number = -1;
        if (p.numbered) {
            number = Ids.isRead(p.body.function()) ? readCounter++ : writeCounter++;
        }
        long target = p.body.function() == Ids.INIT_SSL ? 0 : session;
        S7Data message = new PlusMessage(PlusMessage.REQUEST, p.body.function(), sequence, target, p.flags,
                p.body.with(number)).encode();
        S7Data octets = p.version == PlusFrames.V3 ? FrameTags.encode(sessionKey, message, LONGEST_FRAME)
                : PlusFrames.encode(p.version, message);
        if (tls == null) {
            sendOctets(octets);
            return;
        }
        try {
            tls.send(octets);
        } catch (SSLException e) {
            loop.execute(() -> secureFailure(e));
        }
    }

    private void message(PlusFrames.Message m) {
        if (m.version() == PlusFrames.EVENT) {
            event(SystemEvent.result(m.data()));
            return;
        }
        PlusMessage a = PlusMessage.decode(m.open(sessionKey));
        if (a.kind() == PlusMessage.NOTIFICATION) {
            Subscriber s = subscribers.get(a.session());
            if (s == null && flying != null && flying.body.function() == Ids.CREATE_OBJECT && early.size() < STALE_ANSWERS) {
                early.add(a); // It overtook the answer that gives the number of the subscription.
            } else if (s == null) {
                diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "message that nobody asked for");
            } else {
                s.values(Notification.decode(a.body()));
            }
            return;
        }
        Pending p = flying;
        if (a.kind() != PlusMessage.ANSWER || p == null || a.sequence() != p.sequence) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNMATCHED, peer, "answer that matches no request");
            if (++stale > STALE_ANSWERS) {
                throw new MalformedMessageException("too many answers that match no request");
            }
            return;
        }
        if (a.function() != p.body.function() && a.function() != Ids.ERROR) {
            throw new MalformedMessageException("the answer is for another function than the request");
        }
        flying = null;
        p.cancelTimer();
        if (state == State.READY) {
            answered = true;
            backoff.reset();
        }
        if (a.function() == Ids.ERROR) {
            diagnostics.count(DiagnosticEvent.Type.FAILURE);
            p.answer.completeExceptionally(access(refusal(a.body())));
        } else {
            diagnostics.count(DiagnosticEvent.Type.SUCCESS);
            p.answer.complete(a.body());
        }
        pump();
    }

    private static S7PlusErrorException refusal(S7Data body) {
        long bits = 0;
        try {
            bits = Vlq.u64(new Reader(body));
        } catch (MalformedMessageException e) {
            // The refusal has no reason: 0 tells that.
            bits = 0;
        }
        return new S7PlusErrorException("the request", bits);
    }

    private void event(ReturnValue result) {
        if (result == null || !result.failed()) {
            diagnostics.emit(DiagnosticEvent.Type.SECURITY_UNEXPECTED, peer, "system event");
            return;
        }
        fail("the CPU ended the session", new S7PlusErrorException("to continue the session", result.bits()));
    }

    /**
     * Gives the later messages of a subscription to a receiver. Loop thread only, when the CPU has answered.
     *
     * @param id         the number that the CPU gave
     * @param subscriber the receiver
     */
    public void subscribe(long id, Subscriber subscriber) {
        subscribers.put(id, subscriber);
        List<PlusMessage> waiting = List.copyOf(early);
        early.clear();
        waiting.stream().filter(m -> m.session() == id).forEach(m -> subscriber.values(Notification.decode(m.body())));
    }

    /**
     * Ends the messages for a receiver, if it still has the number. Loop thread only.
     *
     * @param id         the number
     * @param subscriber the receiver
     * @return {@code true} if the CPU still has the subscription
     */
    public boolean unsubscribe(long id, Subscriber subscriber) {
        return subscribers.remove(id, subscriber);
    }

    /** Tells if another connection can still give a session, and prepares it. */
    private boolean another(State was, S7Exception failure) {
        if (status.closed() || ready == null || was == State.READY) {
            return false;
        }
        // After a certificate that nobody trusts, a session without any certificate would be worse.
        if ((was == State.SSL || was == State.TLS) && mayFallBack()
                && !(failure instanceof S7CertificateException)) {
            route = Route.CLEAR;
            return true;
        }
        if (was == State.KEY && provenKey == null && !(failure instanceof S7TimeoutException)) {
            refusedKeys++;
            return true;
        }
        if (route == Route.CLEAR) { // No session came: look at everything again next time.
            route = Route.UNKNOWN;
            provenKey = null;
            refusedKeys = 0;
        }
        return false;
    }

    /** Ends the connection after a failure. If the CPU never answered a request on it, the next one waits. */
    private void fail(String reason, S7Exception failure) {
        boolean opened = state == State.READY;
        boolean again = another(state, failure);
        long wait = again || answered || status.closed() ? 0 : backoff.failed(failure);
        if (!again && (!opened || wait > 0) && !status.closed()) {
            diagnostics.emit(DiagnosticEvent.Type.NETWORK_ERROR, peer, wait == 0 ? reason : reason + "; next attempt in "
                    + wait + " ms, see S7PlusClient.Builder reconnectDelay");
        }
        end(reason, failure, again);
    }

    /** Ends the connection. The requests fail; the next one opens a new connection. */
    private void end(String reason, S7Exception failure, boolean again) {
        status.connected(false);
        boolean wasReady = state == State.READY;
        FramedTcp old = tcp;
        generation++;
        state = State.IDLE;
        tcp = null;
        joiner = null;
        frames = null;
        tls = null;
        secret = null;
        sessionKey = null;
        cpuKey = null;
        noRenewal |= renewing;
        renewing = false;
        renewalDue = false;
        postponed.clear();
        if (renewal != null) {
            renewal.cancel();
        }
        CompletableFuture<Info> waiting = again ? null : ready;
        ready = again ? ready : null;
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
        early.clear();
        Pending sent = flying;
        List<Pending> queued = new ArrayList<>(queue);
        flying = null;
        queue.clear();
        S7Exception notSent = Failures.with(failure, Delivery.NOT_SENT);
        if (waiting != null) {
            waiting.completeExceptionally(notSent);
        }
        if (sent != null) {
            sent.cancelTimer();
            sent.answer.completeExceptionally(Failures.with(failure, Delivery.UNKNOWN));
        }
        for (Pending p : queued) {
            p.cancelTimer();
            p.answer.completeExceptionally(notSent);
        }
        S7Exception own = Failures.with(failure, Delivery.UNKNOWN);
        lost.forEach(s -> s.lost(own));
        if (again) {
            connect();
        }
    }

    private void leave() {
        if (state == State.READY) {
            transmit(request(PlusRequests.delete(0), PlusMessage.FLAGS, false, limits.requestTimeout()));
        }
    }

    /** Ends the connection. The next request opens another one at once. Loop thread only. */
    public void disconnect() {
        backoff.reset();
        if (state != State.IDLE) {
            leave();
            end("ended by the application", new ConnectionClosedException("the application ended the connection"), false);
        }
    }

    /** Ends the session for good. Loop thread only. */
    public void close() {
        leave();
        status.close();
        end(CLIENT_CLOSED, new ConnectionClosedException(CLIENT_CLOSED, Delivery.NOT_SENT), false);
    }
}

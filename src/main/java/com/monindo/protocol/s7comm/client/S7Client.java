package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.BlockEntry;
import com.monindo.protocol.s7comm.BlockInfo;
import com.monindo.protocol.s7comm.BlockType;
import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.ConnectionType;
import com.monindo.protocol.s7comm.CpuIdentity;
import com.monindo.protocol.s7comm.CpuState;
import com.monindo.protocol.s7comm.DeviceProfile;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.Protection;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Area;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.S7ValueException;
import com.monindo.protocol.s7comm.SystemStatusList;
import com.monindo.protocol.s7comm.TextLengthException;
import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.client.internal.ConnectSettings;
import com.monindo.protocol.s7comm.client.internal.Core;
import com.monindo.protocol.s7comm.client.internal.CpuService;
import com.monindo.protocol.s7comm.client.internal.InOrder;
import com.monindo.protocol.s7comm.client.internal.Session;
import com.monindo.protocol.s7comm.client.internal.SharedLoop;
import com.monindo.protocol.s7comm.client.internal.VariableService;
import com.monindo.protocol.s7comm.codec.Bcd;
import com.monindo.protocol.s7comm.codec.Blocks;
import com.monindo.protocol.s7comm.codec.Control;
import com.monindo.protocol.s7comm.codec.StatusLists;
import com.monindo.protocol.s7comm.codec.UserData;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticListener;
import com.monindo.protocol.s7comm.diagnostics.Statistics;
import com.monindo.protocol.s7comm.support.AnomalyReports;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.support.Failures;
import com.monindo.protocol.s7comm.transport.EventLoop;
import java.net.InetAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The client of one SIMATIC S7 CPU. It has one TCP connection.
 *
 * <h2>Life cycle</h2>
 * <ol>
 * <li>{@link #builder(String)} starts the configuration, and {@link Builder#build()} creates the client.</li>
 * <li>The first request opens the connection. {@link #connect()} opens it earlier, and tells what the CPU granted.</li>
 * <li>After a failure of the connection, the next request opens a new one. If the CPU did not answer on the last one, the
 * request fails at once until the {@linkplain Builder#reconnectDelay(Duration, Duration) delay} ends.</li>
 * <li>{@link #close()} ends the connection and fails the requests that wait. Use a try-with-resources statement.</li>
 * </ol>
 * {@snippet class=JavadocSnippetsTest region=quick-start}
 *
 * <h2>Which address a CPU has</h2>
 * {@link Builder#profile(DeviceProfile)} knows this. An S7-300 is at rack 0, slot 2. An S7-1200 or S7-1500 is at rack 0, slot 1. The hardware configuration gives the slot
 * of an S7-400. An S7-200 or a LOGO! has no slot: give its TSAPs with {@link Builder#tsaps(Tsap, Tsap)}.
 *
 * <p>An S7-1200 or S7-1500 lets this client in only if its protection settings permit PUT/GET communication. The client
 * can then read data blocks without optimized access only.
 * {@snippet class=JavadocSnippetsTest region=configure}
 *
 * <h2>Results and errors</h2>
 * Each request returns a {@link CompletionStage} at once.
 * <table class="striped">
 * <caption>Why a returned stage fails</caption>
 * <thead>
 * <tr><th scope="col">Exception</th><th scope="col">Cause</th></tr>
 * </thead>
 * <tbody>
 * <tr><th scope="row">{@link S7ItemException}</th><td>The CPU refused one address. {@link #readAll readAll} and
 *     {@link #writeAll writeAll} give this in their results instead.</td></tr>
 * <tr><th scope="row">{@link TextLengthException}</th><td>The text in the CPU has another length than the address.
 *     Nothing was written.</td></tr>
 * <tr><th scope="row">{@link S7ErrorException}</th><td>The CPU refused the request as a whole.</td></tr>
 * <tr><th scope="row">{@link ConnectionRefusedException}</th><td>The CPU refused the connection. The rack, the slot or
 *     the TSAP is wrong, or the CPU has no free connection.</td></tr>
 * <tr><th scope="row">{@link S7TimeoutException}</th><td>No connection or no answer in time
 *     ({@link ClientLimits#connectTimeout()}, {@link ClientLimits#requestTimeout()}).</td></tr>
 * <tr><th scope="row">{@link ConnectionClosedException}</th><td>The connection did not open or ended, or the client was
 *     closed.</td></tr>
 * <tr><th scope="row">{@link OverloadException}</th><td>Too many jobs wait
 *     ({@link ClientLimits#queuedJobs()}), or a write needs several messages
 *     ({@link Builder#allowSplitWrites(boolean)}).</td></tr>
 * <tr><th scope="row">{@link MalformedMessageException}</th><td>The answer does not follow the protocol, or the octets
 *     are not a value of the data type.</td></tr>
 * </tbody>
 * </table>
 *
 * <p>An argument out of its range causes an {@link IllegalArgumentException} at once.
 *
 * <h2>Threads</h2>
 * The client is safe for use by many threads. The returned stages complete, and the listeners run, on the callback
 * executor: one thread of the client, unless {@link Builder#callbackExecutor(Executor)} or
 * {@link Builder#threads(ClientThreads)} gives another one. Do not block
 * in a callback: a {@code join()} there waits for a stage that the same thread must complete, so it never returns.
 *
 * <h2>Changes of the CPU</h2>
 * Only {@link #write write}, {@link #writeAll writeAll}, {@link #setClock setClock}, {@link #stop stop},
 * {@link #warmRestart warmRestart} and {@link #coldRestart coldRestart} change the CPU. The client never sends them again
 * by itself. After a timeout or a lost connection, you cannot know whether the CPU did the change: read the state first.
 *
 * <p>S7comm does not authenticate CPUs. Use the client on a network that only trusted devices can reach.
 */
public final class S7Client implements AutoCloseable {

    /** The TCP port of a CPU. */
    public static final int DEFAULT_PORT = 102;

    private final Core core;
    private final Session session;
    private final VariableService variables;
    private final CpuService cpu;
    private final boolean retryReads;
    private final Charset charset;
    private final boolean nonFinite;
    private final String peer;
    private final ExecutorService ownCallbacks;
    /** The shared threads, or null. */
    private final SharedLoop threads;
    /** What the shared threads call when they close. */
    private final Runnable closing = this::close;

    private S7Client(Builder b) {
        threads = b.threads == null ? null : SharedLoop.of(b.threads);
        ownCallbacks = b.callbacks != null || threads != null ? null : Executors.newSingleThreadExecutor(
                Thread.ofPlatform().name("s7comm-client-callback").daemon(true).factory());
        Executor callbacks = ownCallbacks != null ? ownCallbacks : b.callbacks != null ? b.callbacks : new InOrder();
        Diagnostics diagnostics = new Diagnostics(b.listener, callbacks);
        core = new Core(threads != null ? threads.loop() : EventLoop.start("s7comm-client-io", diagnostics), diagnostics, callbacks,
                b.anomalyReports ? new AnomalyReports("client", S7Client.class, callbacks, AnomalyReports.systemLogger(),
                        System::nanoTime) : null);
        session = new Session(core, new ConnectSettings(b.host, b.port, b.resolver, b.calling, b.calledTsap(), b.limits,
                b.firstDelay, b.longestDelay, b.jitter, b.onModeTransition));
        variables = new VariableService(session, b.splitWrites, b.rangeReads, b.retryReads ? this::retrying : null);
        charset = b.charset;
        nonFinite = b.nonFinite;
        cpu = new CpuService(session, b.limits.answerOctets());
        retryReads = b.retryReads;
        peer = b.host + ":" + b.port;
    }

    /**
     * Starts the configuration of a client.
     *
     * @param host the name or the IP address of the CPU
     * @return a builder with the default settings
     */
    public static Builder builder(String host) {
        return new Builder(host);
    }

    /** The configuration of a client. Each setter checks its value at once. */
    public static final class Builder {

        private final String host;
        private int port = DEFAULT_PORT;
        private ConnectionType type = ConnectionType.PG;
        private DeviceProfile profile;
        private int rack;
        /** The slot, or -1 before {@link #rackSlot}. */
        private int slot = -1;
        private Tsap calling = Tsap.DEFAULT_CALLING;
        private Tsap called;
        private ClientLimits limits = ClientLimits.defaults();
        private AddressResolver resolver = InetAddress::getByName;
        private Duration firstDelay = Duration.ofSeconds(1);
        private Duration longestDelay = Duration.ofMinutes(1);
        private double jitter = 0.2;
        private Consumer<ModeTransition> onModeTransition;
        private ClientThreads threads;
        private boolean retryReads;
        private boolean splitWrites;
        private boolean rangeReads;
        private boolean nonFinite;
        private Charset charset = StandardCharsets.ISO_8859_1;
        private boolean anomalyReports;
        private Executor callbacks;
        private DiagnosticListener listener = e -> {
        };

        private Builder(String host) {
            if (host.isBlank()) {
                throw new IllegalArgumentException("the host is empty");
            }
            this.host = host;
        }

        /**
         * Sets the TCP port. The default is {@value S7Client#DEFAULT_PORT}.
         *
         * @param newPort 1 to 65535
         * @return this builder
         * @throws IllegalArgumentException if the port is out of range
         */
        public Builder port(int newPort) {
            if (newPort < 1 || newPort > 0xFFFF) {
                throw new IllegalArgumentException("the port must be 1 to 65535");
            }
            this.port = newPort;
            return this;
        }

        /**
         * Sets where the CPU is. The default is the value of the {@link #profile(DeviceProfile) profile}, or rack 0, slot 1
         * without a profile.
         *
         * @param newRack the rack, 0 to 7
         * @param newSlot the slot, 0 to 31
         * @return this builder
         * @throws IllegalArgumentException if a number is out of range
         */
        public Builder rackSlot(int newRack, int newSlot) {
            Tsap.of(type, newRack, newSlot);
            this.rack = newRack;
            this.slot = newSlot;
            this.called = null;
            return this;
        }

        /**
         * Sets the family of the device, which gives the rack and the slot. A value from {@link #rackSlot(int, int)} or
         * {@link #tsaps(Tsap, Tsap)} always wins, in any order of the calls.
         * {@snippet class=JavadocSnippetsTest region=profile}
         *
         * @param newProfile the family. {@link DeviceProfile#S7_400} also needs {@code rackSlot}.
         *                   {@link DeviceProfile#S7_200} and {@link DeviceProfile#LOGO} also need {@code tsaps}
         * @return this builder
         */
        public Builder profile(DeviceProfile newProfile) {
            this.profile = Objects.requireNonNull(newProfile, "profile");
            return this;
        }

        private Tsap calledTsap() {
            if (called != null) {
                return called;
            }
            if (slot >= 0) {
                return Tsap.of(type, rack, slot);
            }
            if (profile == null) {
                return Tsap.of(type, 0, 1);
            }
            return Tsap.of(type, 0, profile.slot().orElseThrow(() -> new IllegalStateException("the profile " + profile
                    + (profile == DeviceProfile.S7_400 ? " needs rackSlot: the hardware configuration gives the values"
                            : " needs tsaps: the project of the device gives the values"))));
        }

        /**
         * Sets what gives the address of each connection. By default, the client asks the name service of the computer for
         * each connection, so it follows a name that gets a new address.
         *
         * @param newResolver the resolver
         * @return this builder
         */
        public Builder addressResolver(AddressResolver newResolver) {
            this.resolver = Objects.requireNonNull(newResolver, "resolver");
            return this;
        }

        /**
         * Sets how long the client waits after a failed connection before a request can open the next one. The time doubles
         * with each failure, up to a bound. The defaults are 1 s and 60 s.
         *
         * <p>A request in this time fails at once, and its {@link S7Exception#delivery() delivery} is {@code NOT_SENT}.
         * {@link S7Client#connect()} does not wait. A connection on which the CPU answered no request counts as a failed one.
         * After an answer, the time starts again from the first value.
         *
         * @param first the first time, 0 to 1 h; 0 turns the delay off
         * @param most  the longest time, {@code first} to 1 h
         * @return this builder
         * @throws IllegalArgumentException if a time is out of range
         */
        public Builder reconnectDelay(Duration first, Duration most) {
            if (first.isNegative() || most.compareTo(first) < 0 || most.compareTo(Duration.ofHours(1)) > 0) {
                throw new IllegalArgumentException("the delays must be 0 to 1 h, and the longest not below the first");
            }
            this.firstDelay = first;
            this.longestDelay = most;
            return this;
        }

        /**
         * Sets the random part of the {@linkplain #reconnectDelay(Duration, Duration) reconnect delay}. The client adds
         * between nothing and this part of the delay, another value each time. So many clients do not come back at the same
         * moment after a network failure. The default is 0.2.
         *
         * @param part 0 for no random part, to 1 for a delay up to two times longer
         * @return this builder
         * @throws IllegalArgumentException if the number is out of range
         */
        public Builder reconnectJitter(double part) {
            if (!(part >= 0 && part <= 1)) {
                throw new IllegalArgumentException("the random part must be 0 to 1");
            }
            this.jitter = part;
            return this;
        }

        /**
         * Sets the receiver of the messages in which a CPU tells that it goes to another state, for example to STOP. In STOP,
         * the CPU still answers reads, but its program does not change the values any more.
         * {@snippet class=JavadocSnippetsTest region=mode-transition}
         *
         * <p>Not every CPU is known to send this message, and it needs an open connection. To be sure, also ask with
         * {@link S7Client#cpuState()} from time to time.
         *
         * <p>The receiver gets at most 10 events in a second. If more messages arrive, it gets the last one.
         *
         * @param receiver the receiver; it runs on the callback executor
         * @return this builder
         */
        public Builder onModeTransition(Consumer<ModeTransition> receiver) {
            this.onModeTransition = Objects.requireNonNull(receiver, "receiver");
            return this;
        }

        /**
         * Lets the client share its network thread with others. The callbacks run on virtual threads, one after the other,
         * unless {@link #callbackExecutor(Executor)} gives an executor. By default, the client has two threads of its own.
         *
         * @param shared the threads; close the client before them
         * @return this builder
         */
        public Builder threads(ClientThreads shared) {
            this.threads = Objects.requireNonNull(shared, "threads");
            return this;
        }

        /**
         * Sets the kind of connection resource that the client takes in the CPU. A CPU has a number of each kind. The
         * default is {@link ConnectionType#PG}.
         *
         * @param newType the kind
         * @return this builder
         */
        public Builder connectionType(ConnectionType newType) {
            this.type = Objects.requireNonNull(newType, "type");
            return this;
        }

        /**
         * Sets the two TSAPs, for a device that has no rack and slot. They replace {@link #rackSlot(int, int)} and
         * {@link #connectionType(ConnectionType)}.
         * {@snippet class=JavadocSnippetsTest region=tsaps}
         *
         * @param newCalling the TSAP of the client; the device can check it
         * @param newCalled  the TSAP of the device
         * @return this builder
         */
        public Builder tsaps(Tsap newCalling, Tsap newCalled) {
            this.calling = Objects.requireNonNull(newCalling, "calling");
            this.called = Objects.requireNonNull(newCalled, "called");
            return this;
        }

        /**
         * Replaces all bounds. The default is {@link ClientLimits#defaults()}.
         *
         * @param newLimits the bounds
         * @return this builder
         */
        public Builder limits(ClientLimits newLimits) {
            this.limits = Objects.requireNonNull(newLimits, "limits");
            return this;
        }

        /**
         * Permits the client to send a read again, once, after a lost connection. The default is {@code false}. It
         * applies to every request that only reads. A request that changes the CPU is never sent again.
         *
         * @param retry {@code true} to send a read again
         * @return this builder
         */
        public Builder retryReads(boolean retry) {
            this.retryReads = retry;
            return this;
        }

        /**
         * Permits the client to write a value that does not fit in one message in several steps. The default is
         * {@code false}: such a write fails with {@link OverloadException} and changes nothing.
         *
         * <p>Between two steps, the program of the CPU sees a part of the new value. A number is never cut. If a step
         * fails, the steps before it stay in the CPU.
         *
         * @param allow {@code true} to permit several steps
         * @return this builder
         */
        public Builder allowSplitWrites(boolean allow) {
            this.splitWrites = allow;
            return this;
        }

        /**
         * Permits the client to write NaN and the infinities. The default is {@code false}: such a write is refused before
         * anything is sent, because a program seldom expects them. Reads always give them.
         *
         * @param allow {@code true} to permit them
         * @return this builder
         */
        public Builder allowNonFiniteWrites(boolean allow) {
            this.nonFinite = allow;
            return this;
        }

        /**
         * Sets the character set of {@link com.monindo.protocol.s7comm.S7Type#CHAR CHAR} and
         * {@link com.monindo.protocol.s7comm.S7Type#STRING STRING}. A CPU does not tell it: STEP 7 uses the code page of the
         * computer of the programmer, for example {@code windows-1252}. The default is ISO 8859-1.
         *
         * <p>An octet that is no character of the set makes the read of its variable fail. The client never puts a
         * replacement character.
         *
         * @param newCharset a character set with one octet for each character
         * @return this builder
         * @throws IllegalArgumentException if a character can take several octets
         */
        public Builder textCharset(Charset newCharset) {
            if (!newCharset.canEncode() || newCharset.newEncoder().maxBytesPerChar() != 1
                    || newCharset.newDecoder().maxCharsPerByte() != 1) {
                throw new IllegalArgumentException(newCharset + " does not have one octet for each character");
            }
            this.charset = newCharset;
            return this;
        }

        /**
         * Permits the short address form for reads of data blocks. It lets one message hold up to 50 variables instead of
         * 20, so many small values need fewer messages. The default is {@code false}: only some CPUs, for example an
         * S7-400, have this form. Others refuse the address with the return code 0x05.
         *
         * @param allow {@code true} to use the short form
         * @return this builder
         */
        public Builder rangeReads(boolean allow) {
            this.rangeReads = allow;
            return this;
        }

        /**
         * Turns the anomaly reports on. A message that the library refuses as malformed, or an answer that matches no job, then gives one line on the
         * {@link System.Logger} named {@code com.monindo.protocol.s7comm.anomaly}: a link to open an issue, and the
         * message without its values, names and passwords. The library sends nothing: you decide whether to share the
         * line. The default is {@code false}.
         *
         * @param enabled {@code true} to log the reports
         * @return this builder
         */
        public Builder anomalyReports(boolean enabled) {
            this.anomalyReports = enabled;
            return this;
        }

        /**
         * Sets the executor that completes the returned stages and runs the listeners. Without one, the client uses one
         * thread of its own, which {@link #close()} stops. The client does not shut down an executor that you give.
         *
         * @param executor the executor
         * @return this builder
         */
        public Builder callbackExecutor(Executor executor) {
            this.callbacks = Objects.requireNonNull(executor, "executor");
            return this;
        }

        /**
         * Sets the receiver of the diagnostic events. The default listener does nothing; the counters of
         * {@link S7Client#statistics()} count the events in any case.
         *
         * @param diagnosticListener the listener; it runs on the callback executor
         * @return this builder
         */
        public Builder diagnostics(DiagnosticListener diagnosticListener) {
            this.listener = Objects.requireNonNull(diagnosticListener, "listener");
            return this;
        }

        /**
         * Creates a client, and starts its threads. It opens no socket and does not resolve the name of the host.
         *
         * @return the client; close it after use
         * @throws IllegalStateException if the {@linkplain #profile(DeviceProfile) profile} needs another setting, or the
         *                               {@linkplain #threads(ClientThreads) shared threads} are closed
         */
        public S7Client build() {
            calledTsap(); // Before a thread starts.
            S7Client client = new S7Client(this);
            if (client.threads != null) {
                client.threads.add(client.closing);
            }
            return client;
        }
    }

    /** A read whose answer has a fixed form: when it does not decode, the message is at fault. */
    private <T> CompletionStage<T> read(Supplier<CompletableFuture<T>> request) {
        return values(() -> request.get().whenComplete((value, failure) -> {
            if (failure != null) {
                session.undecoded(failure);
            }
        }));
    }

    private void retrying() {
        core.diagnostics().emit(DiagnosticEvent.Type.RETRY, peer, "read sent again");
    }

    private <T> CompletionStage<T> values(Supplier<CompletableFuture<T>> request) {
        CompletableFuture<T> first = request.get();
        if (!retryReads) {
            return core.deliver(first);
        }
        return core.deliver(first.exceptionallyCompose(failure -> {
            if (Core.cause(failure) instanceof ConnectionClosedException e) {
                retrying();
                return request.get().exceptionallyCompose(again -> CompletableFuture.failedFuture(
                        Core.cause(again) instanceof S7Exception second ? Failures.afterRetry(e, second)
                                : Core.cause(again)));
            }
            return CompletableFuture.failedFuture(failure);
        }));
    }

    /**
     * Opens the connection, if it is not open.
     *
     * @return what the CPU granted
     */
    public CompletionStage<ConnectionInfo> connect() {
        return core.deliver(session.connectNow());
    }

    /**
     * Tells whether the connection is open. The network can fail at any moment, so a request can still fail.
     *
     * @return {@code true} after the negotiation and until the connection ends
     */
    public boolean isConnected() {
        return session.isConnected();
    }

    /**
     * Ends the present connection, but not the client. The requests that wait fail with {@link ConnectionClosedException}. The
     * next request opens a new connection at once, and this includes the reads of a watch.
     *
     * @return a stage that completes when the connection is ended
     */
    public CompletionStage<Void> disconnect() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        try {
            core.loop().execute(() -> {
                session.disconnect();
                done.complete(null);
            });
        } catch (RejectedExecutionException e) {
            done.complete(null); // The client is closed.
        }
        return core.deliver(done);
    }

    /**
     * Waits for a request and gives its result, or throws its failure. Use it in code that is not asynchronous, and never in
     * a callback of the client.
     * {@snippet class=JavadocSnippetsTest region=await}
     *
     * <p>If the thread is interrupted while it waits, this method keeps the interrupt flag and throws a
     * {@link CancellationException}. It does not take the request back: a write can still be done.
     *
     * @param <T>   the type of the result
     * @param stage the stage of a request
     * @return the result
     * @throws S7Exception           if the request failed: the exception itself, not in another one
     * @throws CancellationException if the thread was interrupted
     * @throws CompletionException   if the stage has another failure; the cause is that failure
     */
    public static <T> T await(CompletionStage<T> stage) {
        try {
            return stage.toCompletableFuture().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            CancellationException interrupted = new CancellationException("interrupted while it waited");
            interrupted.initCause(e);
            throw interrupted;
        } catch (ExecutionException e) {
            Throwable cause = Core.cause(e.getCause());
            if (cause instanceof S7Exception failure) {
                throw failure;
            }
            throw new CompletionException(cause);
        }
    }

    /**
     * Reads a variable.
     * {@snippet class=JavadocSnippetsTest region=read}
     *
     * @param address the address, as {@link S7Address#parse(String)} reads it
     * @return the value; the stage fails with {@link S7ItemException} if the CPU refuses the address
     * @throws IllegalArgumentException if the text is not an address
     */
    public CompletionStage<S7Value> read(String address) {
        return read(S7Address.parse(address));
    }

    /**
     * Reads a variable. A long variable takes several messages. The program of the CPU can change it between two of
     * them. A number always comes from one message.
     *
     * @param address the address
     * @return the value; the stage fails with {@link S7ItemException} if the CPU refuses the address
     */
    public CompletionStage<S7Value> read(S7Address address) {
        List<S7Address> one = List.of(address);
        return core.deliver(variables.read(one).thenApply(l -> result(address, l.get(0), charset).value()));
    }

    static ReadResult result(S7Address a, VariableService.Octets o, Charset charset) {
        if (o.failure() != null) {
            return ReadResult.failed(a, null, o.failure(), o.time());
        }
        try {
            S7Value value = VariableService.decode(a, o.data(), charset);
            // A device can send any octet that is not 0 for a bit.
            return ReadResult.of(a, VariableService.isBit(a) ? S7Data.of(new byte[] {(byte) (value.asBoolean() ? 1 : 0)})
                    : o.data(), value, o.time(), o.message());
        } catch (MalformedMessageException e) {
            return ReadResult.failed(a, o.data(), e, o.time());
        }
    }

    /**
     * Reads several variables with as few messages as possible. A failure of one address or of one
     * message does not stop the others.
     *
     * <p>The stage gives a result for each address also when the connection does not open or ends. When the CPU does not
     * answer, the client sends no other message of this call: see {@link ReadResult#attempted()}.
     * {@snippet class=JavadocSnippetsTest region=read-all}
     *
     * @param addresses the addresses; the list can be empty
     * @return one result for each address, in the same order
     */
    public CompletionStage<List<ReadResult>> readAll(List<S7Address> addresses) {
        List<S7Address> list = List.copyOf(addresses);
        return core.deliver(variables.read(list).thenApply(l -> results(list, l)));
    }

    private List<ReadResult> results(List<S7Address> list, List<VariableService.Octets> octets) {
        List<ReadResult> results = new ArrayList<>(list.size());
        for (int i = 0; i < list.size(); i++) {
            results.add(result(list.get(i), octets.get(i), charset));
        }
        return List.copyOf(results);
    }

    /**
     * Reads the variables of a plan. Neighbours come in one block, so this needs fewer messages than
     * {@link #readAll(List) readAll}, which reads exactly what it gets. The failures are those of {@code readAll}.
     *
     * <p>With {@link Builder#rangeReads(boolean) rangeReads}, the client asks for the blocks with the short address form.
     *
     * @param plan the plan
     * @return one result for each address, in the order of {@link ReadPlan#addresses()}
     */
    public CompletionStage<List<ReadResult>> read(ReadPlan plan) {
        List<S7Address> list = plan.addresses();
        return core.deliver(variables.read(plan, new VariableService.Plan(list, plan.maxGap(), plan.maxBlock()),
                plan.forgotten()).thenApply(l -> results(list, l)));
    }

    /**
     * Reads octets as they are in the memory of the CPU.
     *
     * @param area      the area; not the timers nor the counters
     * @param dataBlock the number of the data block, or 0 in another area
     * @param start     the first octet
     * @param count     the number of octets
     * @return the octets
     * @throws IllegalArgumentException if a number is out of its range
     */
    public CompletionStage<S7Data> readOctets(S7Area area, int dataBlock, int start, int count) {
        S7Address a = S7Address.octets(area, dataBlock, start, count);
        return core.deliver(variables.read(List.of(a)).thenApply(l -> l.get(0).get()));
    }

    /**
     * Writes a variable. <strong>This changes the CPU.</strong>
     * {@snippet class=JavadocSnippetsTest region=write}
     *
     * @param address the address, as {@link S7Address#parse(String)} reads it
     * @param value   the value; its type and its number of elements must be those of the address
     * @return the end of the write; the stage fails with {@link S7ItemException} if the CPU refuses the address
     * @throws IllegalArgumentException if the text is not an address, or the value does not go with it
     */
    public CompletionStage<Void> write(String address, S7Value value) {
        return write(S7Address.parse(address), value);
    }

    /**
     * Writes a variable. <strong>This changes the CPU.</strong>
     *
     * <p>Before it writes a {@link com.monindo.protocol.s7comm.S7Type#STRING STRING} or a
     * {@link com.monindo.protocol.s7comm.S7Type#WSTRING WSTRING}, the client reads the length that the CPU holds. If it is
     * not the length of the address, the stage fails with {@link TextLengthException} and nothing is written. The client
     * writes the present length and the characters only. The octets after them keep their content.
     *
     * @param address the address
     * @param value   the value; its type and its number of elements must be those of the address
     * @return the end of the write; the stage fails with {@link S7ItemException} if the CPU refuses the address, and with
     *         {@link PartialWriteException} if the CPU has only a part of the value
     * @throws IllegalArgumentException if the value does not go with the address, or a CPU refuses every write of it; see
     *                                  {@link S7Address#notWritable()}
     */
    public CompletionStage<Void> write(S7Address address, S7Value value) {
        VariableService.Change change = change(address, value);
        return core.deliver(variables.write(List.of(change)).thenApply(l -> {
            failure(address, l.get(0)).ifPresent(e -> {
                throw e;
            });
            return null;
        }));
    }

    private VariableService.Change change(S7Address address, S7Value value) {
        if (!nonFinite && !value.isFinite()) {
            throw new S7ValueException(S7ValueException.Reason.NOT_FINITE, "nothing was written to " + address
                    + ": the value is NaN or an infinity; see S7Client.Builder allowNonFiniteWrites");
        }
        return VariableService.Change.of(address, value, charset);
    }

    /**
     * Writes a variable, then reads it. <strong>This changes the CPU.</strong>
     *
     * @param address the address, as {@link S7Address#parse(String)} reads it
     * @param value   the value
     * @return as {@link #writeVerified(S7Address, S7Value)}
     * @throws IllegalArgumentException if the text is not an address, or the value does not go with it
     */
    public CompletionStage<S7Value> writeVerified(String address, S7Value value) {
        return writeVerified(S7Address.parse(address), value);
    }

    /**
     * Writes a variable, then reads it, and compares. <strong>This changes the CPU.</strong> No other request of this
     * client goes between the write and the read. The write is sent once, also if the read fails.
     * {@snippet class=JavadocSnippetsTest region=write-verified}
     *
     * <p>The client compares the octets that it sent: of a {@link com.monindo.protocol.s7comm.S7Type#BOOL BOOL} only the
     * bit, of a text only the present length and the characters. A NaN is equal to every other NaN.
     *
     * <p><strong>The program of the CPU can change the variable before the read</strong>, for example a command bit that it
     * resets at once. The stage then fails, but the program did get the value. Use {@link #write(S7Address, S7Value) write}
     * for such a variable.
     *
     * @param address the address
     * @param value   the value; it must fit in one message, also with
     *                {@link Builder#allowSplitWrites(boolean) allowSplitWrites}
     * @return the value that was read. If the CPU confirmed the write but the value is not the same, or the read failed, the
     *         stage fails with {@link WriteNotVerifiedException}. All other failures are those of
     *         {@link #write(S7Address, S7Value) write}
     * @throws IllegalArgumentException as {@link #write(S7Address, S7Value) write}
     */
    public CompletionStage<S7Value> writeVerified(S7Address address, S7Value value) {
        VariableService.Change change = change(address, value);
        return core.deliver(variables.writeAndRead(change).thenApply(v -> {
            failure(address, v.written()).ifPresent(e -> {
                throw e;
            });
            ReadResult read = result(address, v.octets(), charset);
            boolean same = read.isSuccess() && (VariableService.holds(change, read.octets().orElseThrow())
                    || !value.isFinite() && read.value().equals(value));
            if (!same) {
                Writer sent = new Writer();
                change.parts().forEach(p -> sent.octets(p.data()));
                throw new WriteNotVerifiedException(address.toString(), value, sent.data(), read);
            }
            return read.value();
        }));
    }

    private static Optional<S7Exception> failure(S7Address a, VariableService.Written w) {
        return w.confirmed() == 0 ? w.failure()
                : w.failure().map(e -> new PartialWriteException(a.toString(), w.confirmed(), w.total(), e));
    }

    /**
     * Writes several variables, in order. <strong>This changes the CPU.</strong> An address that the CPU or the client
     * refuses does not stop the others. When the CPU does not answer, the client sends nothing more of this call;
     * {@link S7Exception#delivery()} tells for each address if it can have reached the CPU. A text is checked as in {@link #write(S7Address, S7Value) write}.
     * {@snippet class=JavadocSnippetsTest region=write-all}
     *
     * @param requests the addresses and the values; the list can be empty
     * @return the result of each address, in the same order; also when the connection does not open
     * @throws IllegalArgumentException if a value does not go with its address; nothing is written
     */
    public CompletionStage<List<WriteResult>> writeAll(List<WriteRequest> requests) {
        List<VariableService.Change> changes = requests.stream()
                .map(r -> change(r.address(), r.value())).toList();
        return core.deliver(variables.write(changes).thenApply(l -> {
            List<WriteResult> results = new ArrayList<>(changes.size());
            for (int i = 0; i < changes.size(); i++) {
                S7Address a = changes.get(i).address();
                results.add(new WriteResult(a, failure(a, l.get(i))));
            }
            return List.copyOf(results);
        }));
    }

    /**
     * Reads variables again and again, and tells the listener what changed. The first read gives every value. It uses a
     * {@link ReadPlan} with the default settings.
     * {@snippet class=JavadocSnippetsTest region=watch}
     *
     * @param addresses the addresses
     * @param interval  the time between the starts of two reads, 1 ms or more
     * @param listener  receives the changes
     * @return the watch; close it to stop the reads
     * @throws IllegalArgumentException if the list is empty or has more than {@value ReadPlan#MAX_ADDRESSES} addresses, or
     *                                  the interval is shorter than 1 ms
     */
    public Watch watch(List<S7Address> addresses, Duration interval, WatchListener listener) {
        return watch(ReadPlan.of(addresses), interval, listener);
    }

    /**
     * Reads the variables of a plan again and again, and tells the listener what changed. The first read gives every
     * value.
     *
     * @param plan     the plan
     * @param interval the time between the starts of two reads, 1 ms or more
     * @param listener receives the changes
     * @return the watch; close it to stop the reads
     * @throws IllegalArgumentException if the plan has no address or the interval is shorter than 1 ms
     */
    public Watch watch(ReadPlan plan, Duration interval, WatchListener listener) {
        if (plan.addresses().isEmpty() || interval.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("a watch needs an address, and an interval of 1 ms or more");
        }
        return new Watch(core, session::isClosed, interval, () -> read(plan), Objects.requireNonNull(listener, "listener"));
    }

    /**
     * Asks the CPU to send variables of data blocks when they change. The CPU checks them; the client sends no more reads.
     * The first message gives every value.
     *
     * <p>Only some CPUs have this service, for example an S7-400. The stage fails with {@link S7ErrorException} on the
     * others: use {@link #watch watch} there. All the values must fit in one message of the CPU.
     *
     * <p>After a lost connection the client subscribes again, until you close the subscription. The listener then gets
     * every value again.
     * {@snippet class=JavadocSnippetsTest region=subscribe}
     *
     * @param addresses 1 to 50 addresses in data blocks; one of more than 255 octets counts several times
     * @param interval  the time between two checks in the CPU, at most 2550 seconds. The CPU counts in steps of 100 ms,
     *                  1 s or 10 s, and the client rounds up
     * @param listener  receives the changes
     * @return the subscription, after the first answer of the CPU; close it to end the messages
     * @throws IllegalArgumentException if an address is not in a data block, there are too many, or the interval is out of
     *                                  its range
     */
    public CompletionStage<Subscription> subscribe(List<S7Address> addresses, Duration interval, WatchListener listener) {
        return core.deliver(new Subscription(core, session, variables, charset, List.copyOf(addresses), interval,
                Objects.requireNonNull(listener, "listener")).start());
    }

    /**
     * Reads a system status list.
     *
     * @param id    the identifier of the list, 0 to 0xFFFF
     * @param index the index, 0 to 0xFFFF
     * @return the list; the stage fails with {@link S7ErrorException} if the CPU does not have it
     * @throws IllegalArgumentException if a number is out of its range
     */
    public CompletionStage<SystemStatusList> readStatusList(int id, int index) {
        if (id < 0 || id > 0xFFFF || index < 0 || index > 0xFFFF) {
            throw new IllegalArgumentException("the identifier and the index must be 0 to 0xFFFF");
        }
        return read(() -> statusList(id, index));
    }

    private CompletableFuture<SystemStatusList> statusList(int id, int index) {
        return cpu.ask(String.format("status list 0x%04X", id), UserData.CPU, 1, StatusLists.request(id, index))
                .thenApply(StatusLists::decode);
    }

    /**
     * Reads the order number, the firmware and the names of the CPU. A CPU that does not have the list of the names
     * gives empty names.
     *
     * @return the identity
     */
    public CompletionStage<CpuIdentity> identity() {
        return read(() -> statusList(StatusLists.MODULE, 0).thenCompose(module ->
                otherwise(statusList(StatusLists.COMPONENT, 0), () -> CompletableFuture.completedFuture(
                        new SystemStatusList(StatusLists.COMPONENT, 0, List.of())))
                        .thenApply(component -> {
                            CpuIdentity i = StatusLists.identity(module, component);
                            if (core.reports() != null) {
                                core.reports().identity(i);
                            }
                            return i;
                        })));
    }

    /** The first result, or the second one if the CPU refuses the first request. */
    private static <T> CompletableFuture<T> otherwise(CompletableFuture<T> first, Supplier<CompletableFuture<T>> second) {
        return first.exceptionallyCompose(failure -> Core.cause(failure) instanceof S7ErrorException ? second.get()
                : CompletableFuture.failedFuture(failure));
    }

    /**
     * Reads the operating state of the CPU.
     *
     * @return the state
     */
    public CompletionStage<CpuState> cpuState() {
        return read(() -> statusList(StatusLists.STATE, 0).thenApply(StatusLists::state));
    }

    /**
     * Reads the protection level and the position of the switches of the CPU.
     *
     * @return the protection
     */
    public CompletionStage<Protection> protection() {
        return read(() -> otherwise(statusList(StatusLists.PROTECTION, 4),
                () -> statusList(StatusLists.PROTECTION_OLD, 4)).thenApply(StatusLists::protection));
    }

    /**
     * Reads the clock of the CPU. The CPU does not tell the time zone.
     *
     * @return the date and time
     */
    public CompletionStage<LocalDateTime> readClock() {
        return read(() -> cpu.ask("the clock", UserData.CLOCK, 1, S7Data.empty()).thenApply(Bcd::clock));
    }

    /**
     * Sets the clock of the CPU. <strong>This changes the CPU.</strong>
     *
     * @param time the date and time, 1990 to 2089; digits under one millisecond are cut
     * @return the end of the change
     * @throws IllegalArgumentException if the year is out of its range
     */
    public CompletionStage<Void> setClock(LocalDateTime time) {
        if (time.getYear() < 1990 || time.getYear() > 2089) {
            throw new IllegalArgumentException("the year must be 1990 to 2089");
        }
        return core.deliver(cpu.ask("the clock setting", UserData.CLOCK, 2, Bcd.clock(time)).thenApply(d -> null));
    }

    /**
     * Counts the blocks of the program.
     *
     * @return the number of blocks of each type that the CPU lists
     */
    public CompletionStage<Map<BlockType, Integer>> countBlocks() {
        return read(() -> cpu.ask("the block count", UserData.BLOCKS, Blocks.COUNT, S7Data.empty())
                .thenApply(d -> Map.copyOf(Blocks.counts(d))));
    }

    /**
     * Lists the blocks of a type.
     *
     * @param type the type
     * @return the blocks; empty if the CPU has none
     */
    public CompletionStage<List<BlockEntry>> listBlocks(BlockType type) {
        S7Data request = Blocks.listRequest(type);
        return read(() -> cpu.ask("the block list", UserData.BLOCKS, Blocks.LIST, request).exceptionally(failure -> {
            if (Core.cause(failure) instanceof S7ErrorException e && e.error() == Blocks.NOT_FOUND) {
                return S7Data.empty();
            }
            throw new java.util.concurrent.CompletionException(Core.cause(failure));
        }).thenApply(d -> List.copyOf(Blocks.list(type, d))));
    }

    /**
     * Reads the size, the dates and the names of a block.
     *
     * @param type   the type
     * @param number the number, 0 to 65535
     * @return the information; the stage fails with {@link S7ErrorException} if the block does not exist
     * @throws IllegalArgumentException if the number is out of its range
     */
    public CompletionStage<BlockInfo> blockInfo(BlockType type, int number) {
        S7Data request = Blocks.infoRequest(checked(type, number), number);
        return read(() -> cpu.ask("the block information", UserData.BLOCKS, Blocks.INFO, request)
                .thenApply(d -> Blocks.info(type, d)));
    }

    private static BlockType checked(BlockType type, int number) {
        if (number < 0 || number > 0xFFFF) {
            throw new IllegalArgumentException("the block number must be 0 to 65535");
        }
        return Objects.requireNonNull(type, "type");
    }

    /**
     * Reads a block of the program from the CPU, for a backup. The octets have the format of the CPU.
     *
     * @param type   the type
     * @param number the number, 0 to 65535
     * @return the octets of the block
     * @throws IllegalArgumentException if the number is out of its range
     */
    public CompletionStage<S7Data> uploadBlock(BlockType type, int number) {
        checked(type, number);
        return read(() -> cpu.upload(type, number));
    }

    /**
     * Stops the program of the CPU. <strong>This changes the CPU, and can stop the process that it controls.</strong>
     *
     * @return the end of the request
     */
    public CompletionStage<Void> stop() {
        return core.deliver(cpu.send("the stop", Control.stop()));
    }

    /**
     * Starts the program of the CPU and keeps the retentive data. <strong>This changes the CPU, and can start the process
     * that it controls.</strong>
     *
     * @return the end of the request
     */
    public CompletionStage<Void> warmRestart() {
        return core.deliver(cpu.send("the warm restart", Control.start(false)));
    }

    /**
     * Starts the program of the CPU with the initial data. <strong>This changes the CPU, deletes the retentive data, and
     * can start the process that it controls.</strong>
     *
     * @return the end of the request
     */
    public CompletionStage<Void> coldRestart() {
        return core.deliver(cpu.send("the cold restart", Control.start(true)));
    }

    /**
     * Sends the password of the CPU. The CPU permits the protected services on this connection only: send the password
     * again after a lost connection.
     *
     * <p><strong>The protocol does not protect the password.</strong> Anyone who can read the traffic can read it. The
     * client does not keep it and does not log it.
     *
     * @param password 1 to 8 characters; clear the array after the call
     * @return the end of the request; the stage fails with {@link S7ErrorException} if the password is wrong
     * @throws IllegalArgumentException if the password is empty, too long, or has a character outside ISO 8859-1
     */
    public CompletionStage<Void> authenticate(char[] password) {
        S7Data encoded = Control.password(password);
        return core.deliver(cpu.ask("the password", UserData.SECURITY, 1, encoded).thenApply(d -> null));
    }

    /**
     * Ends the access that {@link #authenticate(char[])} opened.
     *
     * @return the end of the request
     */
    public CompletionStage<Void> endAuthentication() {
        return core.deliver(cpu.ask("the end of the access", UserData.SECURITY, 2, S7Data.empty()).thenApply(d -> null));
    }

    /**
     * Returns the number of diagnostic events of each type.
     *
     * @return a snapshot
     */
    public Statistics statistics() {
        return core.diagnostics().statistics();
    }

    /**
     * Ends the connection, fails every request that waits with {@link ConnectionClosedException}, and stops the threads
     * of the client. {@link ClientThreads} go on. A second call does nothing.
     */
    @Override
    public void close() {
        CompletableFuture<Void> ended = new CompletableFuture<>();
        try {
            core.loop().execute(() -> {
                session.close();
                ended.complete(null);
            });
        } catch (RejectedExecutionException e) {
            return;
        }
        if (threads == null) {
            core.loop().close();
        } else {
            threads.remove(closing);
            if (!core.loop().inLoop()) {
                ended.join();
            }
        }
        if (ownCallbacks != null) {
            ownCallbacks.shutdown();
        }
    }
}

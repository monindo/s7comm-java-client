package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.CpuIdentity;
import com.monindo.protocol.s7comm.CpuState;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7CertificateException;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PasswordException;
import com.monindo.protocol.s7comm.S7PlusErrorException;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.S7ValueException;
import com.monindo.protocol.s7comm.SessionSecurity;
import com.monindo.protocol.s7comm.client.AddressResolver;
import com.monindo.protocol.s7comm.client.ClientThreads;
import com.monindo.protocol.s7comm.client.WriteNotVerifiedException;
import com.monindo.protocol.s7comm.client.internal.AuthorityTrust;
import com.monindo.protocol.s7comm.client.internal.CertificatePin;
import com.monindo.protocol.s7comm.client.internal.Core;
import com.monindo.protocol.s7comm.client.internal.InOrder;
import com.monindo.protocol.s7comm.client.internal.PlusSession;
import com.monindo.protocol.s7comm.client.internal.PlusVariables;
import com.monindo.protocol.s7comm.client.internal.SharedLoop;
import com.monindo.protocol.s7comm.client.internal.VariableService;
import com.monindo.protocol.s7comm.codec.Values;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticListener;
import com.monindo.protocol.s7comm.diagnostics.Statistics;
import com.monindo.protocol.s7comm.plus.CpuKey;
import com.monindo.protocol.s7comm.plus.Identification;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.SymbolTree;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.transport.EventLoop;
import java.net.InetAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

/**
 * The client of one S7-1200 or S7-1500 over S7comm-plus. It reads and writes variables by name, in optimized
 * data blocks too.
 *
 * <h2>Which CPU</h2>
 * With the default settings: an S7-1200 from firmware V4.3, an S7-1500 from firmware V2.9, with secure communication. They
 * use TLS. Older firmware has no TLS. {@link Builder#weakestSecurity(SessionSecurity)} permits it, and
 * {@link SessionInfo#security()} tells what a session has.
 *
 * <h2>Trust</h2>
 * The client talks only to a CPU whose certificate you trust. Without a setting, {@link #connect()} fails, and the
 * message gives the SHA-256 of the certificate of the CPU. Compare it with the project, then give it to
 * {@link Builder#trustCertificate(String)}. If the project has a certificate authority, use
 * {@link Builder#trustStore(KeyStore)}.
 * {@snippet class=PlusSnippetsTest region=configure}
 *
 * <h2>Names</h2>
 * A name is that of the project: {@code Tank.level}, {@code Line.motor[2].speed}, or {@code Start} for a tag. Quotes are
 * necessary around a name with a dot or a space: {@code "Tank 1".level}. {@link #symbols(String)} lists them.
 *
 * <p>The client asks the CPU for the names once for each connection, and then uses numbers. If somebody loads another
 * program, a number can be that of another variable. Two rules protect the application:
 * <ul>
 * <li>A <strong>direct member of a data block</strong>, such as {@code Tank.level}, has a checksum. The CPU refuses it if the
 *     variable is another one. The client then asks for the names again, and repeats a read once. It never repeats a write:
 *     the write fails with the reason {@link S7SymbolException.Reason#PROGRAM_CHANGED PROGRAM_CHANGED}, and nothing was
 *     changed.</li>
 * <li>A <strong>member of a structure, an element of an array, an array and a tag</strong> have none that the client knows. A
 *     read gives its value with {@link SymbolResult#programChecked()} {@code false}. A write is refused before it is sent,
 *     unless {@link Builder#allowUncheckedWrites(boolean)} permits it.</li>
 * </ul>
 * {@link Builder#onProgramChange(Consumer)} tells the application.
 *
 * <h2>Results and errors</h2>
 * Each request returns a {@link CompletionStage} at once.
 * <table class="striped">
 * <caption>Why a returned stage fails</caption>
 * <thead>
 * <tr><th scope="col">Exception</th><th scope="col">Cause</th></tr>
 * </thead>
 * <tbody>
 * <tr><th scope="row">{@link S7SymbolException}</th><td>The program has no such name, or it changed.</td></tr>
 * <tr><th scope="row">{@link S7ValueException}</th><td>The value does not fit the variable. Nothing was
 *     written.</td></tr>
 * <tr><th scope="row">{@link S7PlusErrorException}</th><td>The CPU refused the request.</td></tr>
 * <tr><th scope="row">{@link S7CertificateException}</th><td>The certificate of the CPU is not trusted. It has the
 *     certificate, for a person to compare.</td></tr>
 * <tr><th scope="row">{@link S7PasswordException}</th><td>A password is missing, wrong, or cannot be used.</td></tr>
 * <tr><th scope="row">{@link S7Exception}</th><td>The CPU has no TLS, and the settings need it.</td></tr>
 * <tr><th scope="row">{@link ConnectionRefusedException}, {@link ConnectionClosedException}</th><td>The connection did
 *     not open, or ended.</td></tr>
 * <tr><th scope="row">{@link S7TimeoutException}</th><td>No session or no answer in time. {@link PlusLimits} has the
 *     times.</td></tr>
 * <tr><th scope="row">{@link OverloadException}</th><td>A bound of {@link PlusLimits} was reached.</td></tr>
 * <tr><th scope="row">{@link MalformedMessageException}</th><td>The answer does not follow the protocol.</td></tr>
 * </tbody>
 * </table>
 *
 * <h2>Threads</h2>
 * The client is safe for use by many threads. The returned stages complete, and the listeners run, on the callback
 * executor: one thread of the client, unless {@link Builder#callbackExecutor(Executor)} gives another one. Do not block
 * in a callback.
 *
 * <h2>Changes of the CPU</h2>
 * Only {@link #write(String, S7Value) write}, {@link #writeVerified(String, S7Value) writeVerified}, {@link #setClock setClock}, {@link #stop stop} and {@link #start start}
 * change the CPU. The client never sends them again by itself. After a timeout, read the state before you decide.
 */
public final class S7PlusClient implements AutoCloseable {

    /** The TCP port of a CPU. */
    public static final int DEFAULT_PORT = 102;

    private static final long REQUEST_STOP = 1;
    private static final long REQUEST_RUN = 3;
    private static final int SHA_256 = 32;
    /** A CPU ends a session whose key is about an hour old. */
    private static final Duration RENEWAL = Duration.ofMinutes(25);

    private final Core core;
    private final PlusSession session;
    private final PlusVariables variables;
    private final SymbolService service;
    private final PlusSession.Settings settings;
    /** Engines that trust nobody. */
    private final Supplier<SSLEngine> strangers;
    private final Charset charset;
    private final boolean nonFinite;
    private final PlusLimits limits;
    private final char[] password;
    private final ExecutorService ownCallbacks;
    /** The shared threads, or null. */
    private final SharedLoop threads;
    /** What the shared threads call when they close. */
    private final Runnable closing = this::close;

    private S7PlusClient(Builder b) {
        limits = b.limits;
        charset = b.charset;
        nonFinite = b.nonFinite;
        password = b.password == null ? null : b.password.clone();
        threads = b.threads == null ? null : SharedLoop.of(b.threads);
        boolean own = b.callbacks == null && threads == null;
        ownCallbacks = !own ? null : Executors.newSingleThreadExecutor(
                Thread.ofPlatform().name("s7plus-client-callback").daemon(true).factory());
        Executor callbacks = own ? ownCallbacks : b.callbacks != null ? b.callbacks : new InOrder();
        settings = new PlusSession.Settings(b.host, b.port, b.resolver, "SIMATIC-ROOT-HMI", engines(b, b.trusted != null
                ? new AuthorityTrust(b.trusted.getTrustManagers()) : new CertificatePin(b.pin), b.trusted != null && b.verifyHost),
                b.user, password == null ? null : password::clone, limits, b.weakest, b.keys, RENEWAL,
                new PlusSession.Delay(b.firstDelay, b.longestDelay, b.jitter));
        strangers = engines(b, new CertificatePin(S7Data.empty()), false);
        Diagnostics diagnostics = new Diagnostics(b.listener, callbacks);
        core = new Core(threads != null ? threads.loop() : EventLoop.start("s7plus-client-io", diagnostics), diagnostics,
                callbacks, null);
        session = new PlusSession(core, settings);
        variables = new PlusVariables(session, b.checksums, open -> changed(b.onProgramChange, open));
        service = new SymbolService(variables, new SymbolService.Rules(charset, b.splitWrites, b.uncheckedWrites));
    }

    /** The host stays the name that the builder got: the certificate must name it, whatever the address is. */
    private static Supplier<SSLEngine> engines(Builder b, TrustManager trust, boolean withHost) {
        SSLContext context = context(trust);
        String host = b.host;
        int port = b.port;
        return () -> {
            SSLEngine e = context.createSSLEngine(host, port);
            e.setUseClientMode(true);
            SSLParameters p = e.getSSLParameters();
            p.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
            p.setNamedGroups(new String[] {"x25519"}); // Some CPUs fail when they must ask for another group.
            if (withHost) {
                p.setEndpointIdentificationAlgorithm("HTTPS");
            }
            e.setSSLParameters(p);
            return e;
        };
    }

    private static SSLContext context(TrustManager trust) {
        try {
            SSLContext c = SSLContext.getInstance("TLS");
            c.init(null, new TrustManager[] {trust}, null);
            return c;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("this Java cannot use TLS: " + e.getMessage(), e);
        }
    }

    private void changed(Consumer<ProgramChange> receiver, boolean open) {
        ProgramChange event = new ProgramChange(Instant.now(), open);
        try {
            core.callbacks().execute(() -> core.guard(() -> receiver.accept(event)));
        } catch (RejectedExecutionException e) {
            core.diagnostics().count(DiagnosticEvent.Type.HANDLER_ERROR); // The executor of the application takes nothing more.
        }
    }

    /**
     * Starts the configuration of a client.
     *
     * @param host the host name or the address of the CPU
     * @return the builder
     * @throws IllegalArgumentException if the host is blank
     */
    public static Builder builder(String host) {
        return new Builder(host);
    }

    /** The configuration of a client. Each setter checks its value at once. */
    public static final class Builder {

        private final String host;
        private int port = DEFAULT_PORT;
        private S7Data pin = S7Data.empty();
        private TrustManagerFactory trusted;
        private boolean verifyHost = true;
        private SessionSecurity weakest = SessionSecurity.TLS;
        private final List<CpuKey> keys = new ArrayList<>();
        private String user = "";
        private char[] password;
        private PlusLimits limits = PlusLimits.defaults();
        private AddressResolver resolver = InetAddress::getByName;
        private Duration firstDelay = Duration.ofSeconds(1);
        private Duration longestDelay = Duration.ofMinutes(1);
        private double jitter = 0.2;
        private ClientThreads threads;
        private Charset charset = StandardCharsets.ISO_8859_1;
        private boolean nonFinite;
        private boolean splitWrites;
        private boolean uncheckedWrites;
        private boolean checksums = true;
        private Consumer<ProgramChange> onProgramChange = c -> {
        };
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
         * Sets the TCP port. The default is {@value S7PlusClient#DEFAULT_PORT}.
         *
         * @param newPort the port, 1 to 65535
         * @return this builder
         * @throws IllegalArgumentException if the port is out of the range
         */
        public Builder port(int newPort) {
            if (newPort < 1 || newPort > 0xFFFF) {
                throw new IllegalArgumentException("the port must be 1 to 65535");
            }
            this.port = newPort;
            return this;
        }

        /**
         * Trusts one certificate: that of the CPU. It replaces a trust store.
         *
         * @param sha256 the SHA-256 of the certificate: 64 hexadecimal digits, with or without colons
         * @return this builder
         * @throws IllegalArgumentException if the text is not a SHA-256
         */
        public Builder trustCertificate(String sha256) {
            S7Data d = S7Data.ofHex(sha256.replace(":", "").strip().toLowerCase(Locale.ROOT));
            if (d.length() != SHA_256) {
                throw new IllegalArgumentException("a SHA-256 has 64 hexadecimal digits");
            }
            this.pin = d;
            this.trusted = null;
            return this;
        }

        /**
         * Trusts the certificates that the authorities of a store signed. The certificate must also name the host, unless
         * {@link #verifyHost(boolean)} says otherwise. It replaces a trusted certificate.
         *
         * @param store the store, with the certificate authority of the project. The client reads it now
         * @return this builder
         * @throws IllegalArgumentException if the store is empty or not loaded
         */
        public Builder trustStore(KeyStore store) {
            try {
                if (store.size() == 0) {
                    throw new IllegalArgumentException("the trust store has no certificate");
                }
                this.trusted = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trusted.init(store);
            } catch (KeyStoreException e) {
                throw new IllegalArgumentException("the trust store is not loaded", e);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
            return this;
        }

        /**
         * Sets whether a certificate from a trust store must name the host. The default is {@code true}. Without this check,
         * each device with a certificate of the same authority can take the place of the CPU.
         *
         * @param verify {@code false} to accept a certificate for another name
         * @return this builder
         */
        public Builder verifyHost(boolean verify) {
            this.verifyHost = verify;
            return this;
        }

        /**
         * Sets the weakest protection of a session that the client accepts. The default is {@link SessionSecurity#TLS}.
         *
         * <p>The client always tries TLS first. An S7-1200 before V4.3 and an S7-1500 before V2.9 need
         * {@link SessionSecurity#SESSION_KEY}. Everybody on the network can then read the values, and an attacker can take the
         * place of the CPU: use it on a separate network only. After a session over TLS, or a certificate that is not trusted,
         * the client accepts nothing weaker.
         *
         * @param security the weakest protection
         * @return this builder
         */
        public Builder weakestSecurity(SessionSecurity security) {
            this.weakest = Objects.requireNonNull(security, "security");
            return this;
        }

        /**
         * Adds a public key of a CPU without TLS. The client knows the keys that are public. It needs this only for a CPU whose
         * key is another one: the failure of {@link S7PlusClient#connect()} tells it. Call it once for each key.
         *
         * @param key the family with two digits, a colon, and the key in hexadecimal: {@code 00:}, {@code 01:} and 80 digits
         *            for an S7-1500 and an S7-1200, {@code 03:} and 128 digits for a simulator
         * @return this builder
         * @throws IllegalArgumentException if the text has another form
         */
        public Builder cpuPublicKey(String key) {
            keys.add(CpuKey.parse(key));
            return this;
        }

        /**
         * Sets the password of an access level of the CPU. The client sends it once for each connection, and only if the CPU
         * restricts the access. After a refusal it does not send it again.
         *
         * <p>S7-1500 from V3.1, S7-1200 from V4.7 and PLCSIM Advanced need Java 25 or later for this. The client looks at the
         * Java that runs it: there is no setting. A session without any protection never gets the password.
         *
         * @param newPassword the password, copied
         * @return this builder
         * @throws IllegalArgumentException if the password is empty
         */
        public Builder password(char[] newPassword) {
            return credentials("", newPassword);
        }

        /**
         * Sets a user of the CPU and the password. Firmware before V3.1 (S7-1500) or V4.7 (S7-1200) has no users: use
         * {@link #password(char[])} there.
         *
         * @param newUser     the user name
         * @param newPassword the password, copied
         * @return this builder
         * @throws IllegalArgumentException if the password is empty
         */
        public Builder credentials(String newUser, char[] newPassword) {
            if (newPassword.length == 0) {
                throw new IllegalArgumentException("the password is empty");
            }
            this.user = Objects.requireNonNull(newUser, "user");
            this.password = newPassword.clone();
            return this;
        }

        /**
         * Sets the bounds.
         *
         * @param newLimits the bounds
         * @return this builder
         */
        public Builder limits(PlusLimits newLimits) {
            this.limits = Objects.requireNonNull(newLimits, "limits");
            return this;
        }

        /**
         * Sets what gives the address of each connection. By default, the client asks the name service of the computer for
         * each connection. With {@link #verifyHost(boolean) verifyHost}, the certificate must still name the host of the
         * builder, not this address.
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
         * {@link S7PlusClient#connect()} does not wait. A connection on which the CPU answered no request after the opening of the
         * session counts as a failed one.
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
         * Sets the random part of the {@linkplain #reconnectDelay(Duration, Duration) reconnect delay}, so that many clients
         * do not come back at the same moment. The default is 0.2.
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
         * Sets the character set of {@link S7Type#CHAR CHAR} and {@link S7Type#STRING STRING}. A CPU does not tell it: STEP 7
         * uses the code page of the computer of the programmer. The default is ISO 8859-1.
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
         * Permits the client to write NaN and the infinities. The default is {@code false}: such a write is refused before
         * anything is sent. Reads always give them.
         *
         * @param allow {@code true} to permit them
         * @return this builder
         */
        public Builder allowNonFiniteWrites(boolean allow) {
            this.nonFinite = allow;
            return this;
        }

        /**
         * Permits the client to write an array that needs several requests: one of more than about 50 values. The default is
         * {@code false}: such a write fails with {@link OverloadException} and changes nothing.
         *
         * <p>Between two requests, the program of the CPU sees a part of the new values. If a request fails, the ones before
         * it stay in the CPU.
         *
         * @param allow {@code true} to permit several requests
         * @return this builder
         */
        public Builder allowSplitWrites(boolean allow) {
            this.splitWrites = allow;
            return this;
        }

        /**
         * Permits a write by name when the CPU has no way to check that its program is still the one that gave the names. The
         * default is {@code false}: such a write fails with the reason
         * {@link S7SymbolException.Reason#PROGRAM_NOT_CHECKED PROGRAM_NOT_CHECKED}.
         *
         * <p><strong>Danger:</strong> with {@code true}, a write after a change of the program can go to another variable,
         * without a failure. After each change of the program, call {@link S7PlusClient#forgetSymbols()} before you write.
         *
         * @param allow {@code true} to permit such a write
         * @return this builder
         */
        public Builder allowUncheckedWrites(boolean allow) {
            this.uncheckedWrites = allow;
            return this;
        }

        /**
         * Tells whether the client sends the checksum of a variable, so that the CPU refuses the address of an earlier program.
         * The default is {@code true}. The client knows the checksum only of a direct member of a data block that is not
         * an array.
         *
         * <p>Give {@code false} only for a CPU that refuses the checksums of its own variables. Then no read is checked, and a
         * write by name needs {@link #allowUncheckedWrites(boolean) allowUncheckedWrites}.
         *
         * @param send {@code false} to send none
         * @return this builder
         */
        public Builder sendChecksums(boolean send) {
            this.checksums = send;
            return this;
        }

        /**
         * Sets the receiver of the changes of the program. The client sees a change when the CPU refuses a variable with a checksum, when it
         * connects again, or after {@link S7PlusClient#forgetSymbols()}. It does not look for one by itself.
         *
         * @param receiver the receiver; it runs on the callback executor
         * @return this builder
         */
        public Builder onProgramChange(Consumer<ProgramChange> receiver) {
            this.onProgramChange = Objects.requireNonNull(receiver, "receiver");
            return this;
        }

        /**
         * Sets the executor that completes the returned stages and runs the listeners.
         *
         * @param executor the executor. The client does not shut it down.
         * @return this builder
         */
        public Builder callbackExecutor(Executor executor) {
            this.callbacks = Objects.requireNonNull(executor, "executor");
            return this;
        }

        /**
         * Sets the receiver of the diagnostic events.
         *
         * @param diagnosticListener the receiver
         * @return this builder
         */
        public Builder diagnostics(DiagnosticListener diagnosticListener) {
            this.listener = Objects.requireNonNull(diagnosticListener, "listener");
            return this;
        }

        /**
         * Creates the client. It opens no connection yet.
         *
         * @return the client
         * @throws IllegalStateException if this Java cannot use TLS, or the {@linkplain #threads(ClientThreads) shared
         *                               threads} are closed
         */
        public S7PlusClient build() {
            S7PlusClient client = new S7PlusClient(this);
            if (client.threads != null) {
                client.threads.add(client.closing);
            }
            return client;
        }
    }

    private <T> CompletionStage<T> run(Function<PlusSession.Info, CompletableFuture<T>> request) {
        return core.deliver(session.run(request));
    }

    /**
     * Opens the session now, and tells what the CPU says about it. The other methods open it when necessary. It does not wait
     * for the {@linkplain Builder#reconnectDelay(Duration, Duration) reconnect delay}.
     *
     * @return the session
     */
    public CompletionStage<SessionInfo> connect() {
        return core.deliver(session.connectNow().thenApply(i -> new SessionInfo(i.device(), i.project(),
                SessionInfo.Access.of(i.protection()), i.security(), i.protocol(),
                Optional.ofNullable(i.certificate()).map(CpuCertificate::of))));
    }

    /**
     * Tells whether the session is open. The network can fail at any moment, so a request can still fail.
     *
     * @return {@code true} after the opening of the session and until it ends
     */
    public boolean isConnected() {
        return session.isConnected();
    }

    /**
     * Ends the present connection, but not the client. The requests that wait fail with {@link ConnectionClosedException}. The
     * next request opens a new connection at once, and this includes the subscriptions.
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
     * Connects only to see the certificate of the CPU, for a screen that asks a person to trust it. It uses a connection of
     * its own, and ends it before TLS is up: the CPU gets no password and no request for a value. It trusts nothing, and
     * changes no setting of this client.
     * {@snippet class=PlusSnippetsTest region=certificate}
     *
     * @return the certificate; the stage fails with {@link S7Exception} if the CPU has no TLS or does not answer
     */
    public CompletionStage<CpuCertificate> readCertificate() {
        Diagnostics quiet = new Diagnostics(e -> {
        }, Runnable::run);
        PlusSession.Settings s = settings;
        PlusSession stranger = new PlusSession(new Core(core.loop(), quiet, core.callbacks(), null), new PlusSession.Settings(
                s.host(), s.port(), s.resolver(), s.called(), strangers, "", null, limits, SessionSecurity.TLS, List.of(),
                RENEWAL, new PlusSession.Delay(Duration.ZERO, Duration.ZERO, 0)));
        return core.deliver(stranger.connectNow().handle((info, failure) -> {
            if (Core.cause(failure) instanceof S7CertificateException e) {
                return CpuCertificate.of(e);
            }
            throw Core.cause(failure) instanceof S7Exception e ? e
                    : new IllegalStateException("the session must not open", failure);
        }));
    }

    /**
     * Lists the data blocks of the program.
     *
     * @return the blocks by number
     */
    public CompletionStage<List<DataBlock>> dataBlocks() {
        return run(i -> variables.program().thenApply(p -> p.blocks().stream()
                .map(b -> new DataBlock(b.number(), b.name(), b.type() != 0)).toList()));
    }

    /**
     * Lists the data blocks, and the tags of the inputs, outputs and markers: the first step for a screen on which a person
     * chooses a variable. It is the same as {@link #browse(String, int) browse("", 0)}.
     * {@snippet class=PlusSnippetsTest region=browse}
     *
     * @return the first entries, at most {@link PlusLimits#browseStep()}
     */
    public CompletionStage<BrowsePage> browse() {
        return browse("", 0);
    }

    /**
     * Lists the entries one level below a name.
     *
     * @param parent the name of an entry that {@linkplain SymbolNode.Kind#hasEntries() has entries}; an empty text for the
     *               data blocks and the tags
     * @param from   the first entry to give, from 0; {@link BrowsePage#next()} gives the next value
     * @return at most {@link PlusLimits#browseStep()} entries; the stage fails with {@link S7SymbolException} if the name has no
     *         entries
     * @throws IllegalArgumentException if {@code from} is negative
     */
    public CompletionStage<BrowsePage> browse(String parent, int from) {
        Objects.requireNonNull(parent, "parent");
        if (from < 0) {
            throw new IllegalArgumentException("the first entry must be 0 or more");
        }
        return run(i -> variables.program().thenApply(p -> {
            List<SymbolTree.Child> all;
            try {
                all = p.tree().children(parent);
            } catch (SymbolTree.NameException e) {
                throw SymbolService.failure(e);
            }
            int start = Math.min(from, all.size());
            int end = (int) Math.min(all.size(), (long) start + limits.browseStep());
            return new BrowsePage(all.subList(start, end).stream().map(S7PlusClient::node).toList(),
                    end < all.size() ? OptionalInt.of(end) : OptionalInt.empty());
        }));
    }

    private static SymbolNode node(SymbolTree.Child c) {
        Optional<Symbol> symbol = Optional.ofNullable(c.variable()).map(SymbolService::symbol);
        SymbolNode.Kind kind = c.block() ? SymbolNode.Kind.DATA_BLOCK
                : symbol.isPresent() ? SymbolNode.Kind.VARIABLE
                : c.member().type() == 0 ? SymbolNode.Kind.NOT_SUPPORTED
                : c.element() || c.member().dimensions().isEmpty() ? SymbolNode.Kind.STRUCTURE : SymbolNode.Kind.STRUCTURE_ARRAY;
        String type = symbol.map(Symbol::typeText).orElse(switch (kind) {
            case STRUCTURE -> "Struct";
            case STRUCTURE_ARRAY -> "Array of Struct";
            default -> "";
        });
        return new SymbolNode(c.name(), kind, type, symbol, kind != SymbolNode.Kind.VARIABLE
                ? Optional.of(S7ValueException.Reason.WRONG_KIND) : Optional.empty());
    }

    /**
     * Lists the variables of a data block. An array of a basic type is one entry. The members of a structure are one entry
     * each. A variable whose data type has no {@link S7Type} is not in the list; {@link #browse(String, int)} shows it.
     *
     * @param dataBlock the name of the block, without quotes
     * @return the variables in the order of the block
     */
    public CompletionStage<List<Symbol>> symbols(String dataBlock) {
        Objects.requireNonNull(dataBlock, "dataBlock");
        return run(i -> variables.program().thenApply(p -> {
            if (dataBlock.isEmpty() || p.blocks().stream().noneMatch(b -> b.name().equals(dataBlock))) {
                throw new S7SymbolException(S7SymbolException.Reason.NOT_FOUND, "the CPU has no data block named "
                        + SymbolTree.quoted(dataBlock), Delivery.NOT_SENT);
            }
            return list(p, dataBlock);
        }));
    }

    /**
     * Lists the variables of every data block, and the tags of the inputs, outputs and markers. For a large program, use
     * {@link #browse()}: this list fails above {@link PlusLimits#listedSymbols()}.
     *
     * @return the variables
     */
    public CompletionStage<List<Symbol>> symbols() {
        return run(i -> variables.program().thenApply(p -> list(p, null)));
    }

    private List<Symbol> list(PlusVariables.Program program, String block) {
        List<Symbol> l = new ArrayList<>();
        program.tree().list(block, v -> {
            if (l.size() == limits.listedSymbols()) {
                throw new OverloadException("the program has more variables than PlusLimits listedSymbols");
            }
            l.add(SymbolService.symbol(v));
        });
        return List.copyOf(l);
    }

    /**
     * Finds a variable by its name.
     *
     * @param name the name
     * @return the variable, with its name as {@link #symbols()} gives it; the stage fails with {@link S7SymbolException} if
     *         there is none
     */
    public CompletionStage<Symbol> symbol(String name) {
        Objects.requireNonNull(name, "name");
        return run(i -> variables.program().thenApply(p -> {
            SymbolService.Found f = SymbolService.find(p, SymbolService.Wanted.of(name));
            if (f.failure() != null) {
                throw f.failure();
            }
            return SymbolService.symbol(f.variable());
        }));
    }

    /**
     * Forgets the names of the program. The next request that needs them asks the CPU again. The client does this by itself
     * after a new connection, and when the CPU refuses a checksum. Call it after a change of the program if the CPU has no
     * checksums: see {@link SymbolResult#programChecked()}.
     */
    public void forgetSymbols() {
        try {
            core.loop().execute(variables::forget);
        } catch (RejectedExecutionException e) {
            return; // The client is closed: it has no names.
        }
    }

    /** Gives a result for each name, also when the connection does not open or ends. */
    private CompletionStage<List<SymbolResult>> all(List<String> names,
            Supplier<CompletableFuture<List<SymbolResult>>> read) {
        return core.deliver(session.run(i -> read.get()).exceptionally(failure -> {
            if (!(Core.cause(failure) instanceof S7Exception e)) {
                throw new CompletionException(Core.cause(failure));
            }
            Instant now = Instant.now();
            return names.stream().map(n -> SymbolResult.failed(n, null, e, now)).toList();
        }));
    }

    /**
     * Reads a variable: one value, or all the values of an array.
     *
     * @param name the name
     * @return the value
     */
    public CompletionStage<S7Value> read(String name) {
        return run(i -> service.read(List.of(SymbolService.Wanted.of(name))).thenApply(l -> l.get(0).value()));
    }

    /**
     * Reads a variable, and checks that it still has the type of the symbol.
     *
     * @param symbol the variable
     * @return the value
     */
    public CompletionStage<S7Value> read(Symbol symbol) {
        SymbolService.Wanted w = SymbolService.Wanted.of(symbol);
        return run(i -> service.read(List.of(w)).thenApply(l -> l.get(0).value()));
    }

    /**
     * Reads variables, in as few requests as possible. Values from different requests can come from different cycles of the
     * CPU. A failure of one name or of one request does not stop the others: a name that the program does not have
     * gives a {@link S7SymbolException} in its own result.
     *
     * @param names the names
     * @return a result for each name, in order, also when the connection does not open
     */
    public CompletionStage<List<SymbolResult>> readAll(List<String> names) {
        List<String> list = List.copyOf(names);
        return all(list, () -> service.read(list.stream().map(SymbolService.Wanted::of).toList()));
    }

    /**
     * Reads the variables of a plan, as {@link #readAll(List)}. Use it for variables that you read again and again.
     *
     * @param plan the plan
     * @return a result for each variable of the plan, in order, also when the connection does not open
     */
    public CompletionStage<List<SymbolResult>> read(SymbolPlan plan) {
        return all(plan.symbols().stream().map(Symbol::name).toList(), () -> service.read(plan));
    }

    private void finite(String what, S7Value value) {
        if (!nonFinite && !value.isFinite()) {
            throw new S7ValueException(S7ValueException.Reason.NOT_FINITE, "nothing was written to " + what
                    + ": the value is NaN or an infinity; see S7PlusClient.Builder allowNonFiniteWrites");
        }
    }

    private static void fits(Symbol symbol, S7Value value) {
        if (value.type() != symbol.type() || value.count() != symbol.count()) {
            throw new S7ValueException(S7ValueException.Reason.WRONG_KIND, symbol.name() + " needs " + symbol.typeText()
                    + ", not " + value.count() + " " + value.type());
        }
    }

    /**
     * Writes a variable. <strong>This changes the CPU.</strong> An array needs all its values.
     *
     * @param name  the name
     * @param value the value, with the data type of the variable
     * @return the end of the write. The stage fails with {@link S7ValueException} if the value does not fit the variable, and
     *         with {@link S7SymbolException} if the program changed: nothing was written then
     * @throws S7ValueException if the value is NaN or an infinity; see {@link Builder#allowNonFiniteWrites(boolean)}
     */
    public CompletionStage<Void> write(String name, S7Value value) {
        finite(name, value);
        return run(i -> service.write(SymbolService.Wanted.of(name), value));
    }

    /**
     * Writes a variable, if it still has the type of the symbol. <strong>This changes the CPU.</strong>
     *
     * @param symbol the variable
     * @param value  the value
     * @return as {@link #write(String, S7Value)}
     * @throws S7ValueException if the value does not go with the symbol, or is NaN or an infinity
     */
    public CompletionStage<Void> write(Symbol symbol, S7Value value) {
        fits(symbol, value);
        finite(symbol.name(), value);
        return run(i -> service.write(SymbolService.Wanted.of(symbol), value));
    }

    /**
     * Writes a variable, then reads it, and compares. <strong>This changes the CPU.</strong> No other request of this client
     * goes between the write and the read. The write is sent once, also if the read fails.
     * {@snippet class=PlusSnippetsTest region=write-verified}
     *
     * <p>Of a text, only the present characters count. A NaN is equal to every other NaN.
     *
     * <p><strong>The program of the CPU can change the variable before the read</strong>, for example a command bit that it
     * resets at once. The stage then fails, but the program did get the value.
     *
     * @param name  the name
     * @param value the value; it must fit in one request
     * @return the value that was read. If the CPU confirmed the write but the value is not the same, or the read failed, the
     *         stage fails with {@link WriteNotVerifiedException}. All other failures are those of
     *         {@link #write(String, S7Value)}
     * @throws S7ValueException as {@link #write(String, S7Value)}
     */
    public CompletionStage<S7Value> writeVerified(String name, S7Value value) {
        finite(name, value);
        return run(i -> service.writeVerified(SymbolService.Wanted.of(name), value));
    }

    /**
     * Writes a variable if it still has the type of the symbol, then reads it, and compares.
     * <strong>This changes the CPU.</strong>
     *
     * @param symbol the variable
     * @param value  the value; it must fit in one request
     * @return as {@link #writeVerified(String, S7Value)}
     * @throws S7ValueException as {@link #write(Symbol, S7Value)}
     */
    public CompletionStage<S7Value> writeVerified(Symbol symbol, S7Value value) {
        fits(symbol, value);
        finite(symbol.name(), value);
        return run(i -> service.writeVerified(SymbolService.Wanted.of(symbol), value));
    }

    private static ItemAddress octets(S7Address a) {
        long area = switch (a.area()) {
            case DATA_BLOCK -> Ids.DATA_BLOCK + a.dataBlock();
            case INPUTS -> Ids.INPUTS;
            case OUTPUTS -> Ids.OUTPUTS;
            case MARKERS -> Ids.MARKERS;
            default -> throw new IllegalArgumentException("S7comm-plus reads addresses in data blocks, inputs, outputs and"
                    + " markers");
        };
        return ItemAddress.octets(area, a.start(), a.octets());
    }

    /**
     * Reads an address, as the classic protocol does. A data block with optimized access has no addresses, and the CPU
     * refuses the read.
     *
     * @param address the address in a data block, the inputs, the outputs or the markers
     * @return the value
     * @throws IllegalArgumentException if the address is in another area
     */
    public CompletionStage<S7Value> read(S7Address address) {
        ItemAddress item = octets(address);
        return run(i -> variables.read(List.of(item)).thenApply(l -> Values.decode(address,
                variables.octets(l.get(0), address.toString(), address.octets()), charset)));
    }

    /**
     * Writes an address of a data block without optimized access, or of the inputs, outputs or markers.
     *
     * <p>Before it writes a {@link S7Type#STRING} or a {@link S7Type#WSTRING}, the client reads the length that the CPU
     * holds. If it is not the length of the address, the stage fails with
     * {@link com.monindo.protocol.s7comm.TextLengthException} and nothing is written.
     *
     * @param address the address
     * @param value   the value
     * @return the end of the write
     * @throws IllegalArgumentException if the address is in another area, or a single bit: the protocol writes whole
     *                                  octets at an address, so write a bit by its name;
     *                                  or if an array of texts does not fit in one request
     */
    public CompletionStage<Void> write(S7Address address, S7Value value) {
        Encoded e = encoded(address, value);
        return run(i -> write(address, e));
    }

    /** A value for an address, as it goes to the CPU. */
    private record Encoded(VariableService.Change change, List<ItemAddress> items, List<PlusValue> data) {
    }

    private Encoded encoded(S7Address address, S7Value value) {
        if (address.type() == S7Type.BOOL && address.count() % 8 != 0) {
            throw new IllegalArgumentException("S7comm-plus writes whole octets at an address: write a bit by its name");
        }
        finite(address.toString(), value);
        VariableService.Change c = VariableService.Change.of(address, value, charset);
        List<ItemAddress> items = c.parts().stream().map(p -> octets(p.address())).toList();
        List<PlusValue> data = c.parts().stream().map(p -> PlusValue.blob(p.data())).toList();
        if (!PlusVariables.together(items, data)) {
            throw new IllegalArgumentException("the texts do not fit in one request: write them one by one");
        }
        return new Encoded(c, items, data);
    }

    private CompletableFuture<Void> write(S7Address address, Encoded e) {
        return lengths(address).thenCompose(checked -> variables.write(address.toString(), e.items, e.data, null));
    }

    /**
     * Writes an address, then reads it, and compares, as {@link #writeVerified(String, S7Value)} does with a name.
     * <strong>This changes the CPU.</strong>
     *
     * @param address the address, as for {@link #write(S7Address, S7Value)}
     * @param value   the value
     * @return the value that was read; it fails as {@link #writeVerified(String, S7Value)}
     * @throws IllegalArgumentException as {@link #write(S7Address, S7Value)}
     */
    public CompletionStage<S7Value> writeVerified(S7Address address, S7Value value) {
        Encoded e = encoded(address, value);
        ItemAddress whole = octets(address);
        String what = address.toString();
        return run(i -> write(address, e).thenCompose(x -> variables.readNext(List.of(whole))).thenApply(l -> {
            PlusVariables.Outcome o = l.get(0);
            SymbolResult read;
            S7Data data = null;
            try {
                data = variables.octets(o, what, address.octets());
                read = SymbolResult.of(what, data, Values.decode(address, data, charset), o.time(), o.message(), false);
            } catch (S7Exception failure) {
                read = SymbolResult.failed(what, data, failure, o.time());
            }
            if (read.isSuccess() && (VariableService.holds(e.change, data)
                    || !value.isFinite() && read.value().equals(value))) {
                return read.value();
            }
            Writer sent = new Writer();
            e.change.parts().forEach(p -> sent.octets(p.data()));
            throw new WriteNotVerifiedException(what, value, sent.data(), read);
        }));
    }

    /** Checks the lengths in front of the texts. A text of another length must not be written: it would change its neighbour. */
    private CompletableFuture<Void> lengths(S7Address address) {
        List<S7Address> headers = Values.headers(address);
        if (headers.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return variables.read(headers.stream().map(S7PlusClient::octets).toList()).thenApply(l -> {
            for (int i = 0; i < headers.size(); i++) {
                Values.checkHeader(address, variables.octets(l.get(i), address.toString(), headers.get(i).octets()));
            }
            return null;
        });
    }

    /**
     * Asks the CPU to send variables by itself: all of them first, then the changes. A name that the program does not have
     * gives its failure to the listener, and the others work.
     *
     * @param names    the names. A subscription of the CPU holds about 25 values: a longer list takes several, up to
     *                 {@link PlusLimits#subscriptions()}. If the CPU refuses one, the stage fails and none stays
     * @param cycle    how often the CPU looks for changes, 10 ms to 1 hour
     * @param listener the receiver of the values
     * @return the subscription, when the CPU accepted it
     * @throws IllegalArgumentException if there is no name, or the cycle is out of the range
     */
    public CompletionStage<SymbolSubscription> subscribe(List<String> names, Duration cycle, SymbolListener listener) {
        return core.deliver(new SymbolSubscription(core, session, variables, service, limits, List.copyOf(names), cycle,
                Objects.requireNonNull(listener, "listener")).start());
    }

    /**
     * Reads the operating state.
     *
     * @return the state
     */
    public CompletionStage<CpuState> cpuState() {
        return run(i -> variables.state().thenApply(CpuState::ofCode));
    }

    /**
     * Reads the identification of the CPU. The names of the station and the module are empty: this protocol has them
     * elsewhere.
     *
     * @return the order number, the firmware and the serial number
     */
    public CompletionStage<CpuIdentity> identity() {
        return run(i -> variables.attribute(Ids.IDENTIFICATION, Ids.RECORD_0, "the identification")
                .thenApply(v -> Identification.decode(v.asOctets())));
    }

    /**
     * Reads the clock.
     *
     * @return the time
     */
    public CompletionStage<Instant> readClock() {
        return run(i -> variables.attribute(Ids.CPU_COMMON, Ids.CLOCK, "the clock").thenApply(v -> {
            long nanos = v.asNumber();
            return Instant.ofEpochSecond(Long.divideUnsigned(nanos, 1_000_000_000), Long.remainderUnsigned(nanos,
                    1_000_000_000));
        }));
    }

    /**
     * Sets the clock.
     *
     * @param time the time, from 1970 to 2262
     * @return the end of the request
     * @throws IllegalArgumentException if the CPU cannot hold the time
     */
    public CompletionStage<Void> setClock(Instant time) {
        if (time.getEpochSecond() < 0 || time.getEpochSecond() >= Long.MAX_VALUE / 1_000_000_000) {
            throw new IllegalArgumentException("the time must be from 1970 to 2262");
        }
        long nanos = time.getEpochSecond() * 1_000_000_000 + time.getNano();
        return run(i -> variables.setAttribute(Ids.CPU_COMMON, Ids.CLOCK,
                PlusValue.number(PlusValue.TIMESTAMP, nanos), "the clock setting"));
    }

    /**
     * Stops the CPU: it no longer executes its program, and its outputs go to their safe state.
     *
     * @return the end of the request
     */
    public CompletionStage<Void> stop() {
        return control(REQUEST_STOP, "the stop");
    }

    /**
     * Starts the CPU.
     *
     * @return the end of the request
     */
    public CompletionStage<Void> start() {
        return control(REQUEST_RUN, "the start");
    }

    private CompletionStage<Void> control(long state, String what) {
        return run(i -> variables.setAttribute(Ids.CPU_UNIT, Ids.STATE_REQUEST, PlusValue.number(PlusValue.DINT, state),
                what));
    }

    /**
     * Returns the counters of the diagnostic events.
     *
     * @return the counters since the creation of the client
     */
    public Statistics statistics() {
        return core.diagnostics().statistics();
    }

    /**
     * Ends the session and the connection, and fails the requests that wait. {@link ClientThreads} go on. A second call does nothing.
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
        if (password != null) {
            Arrays.fill(password, '\0');
        }
        if (ownCallbacks != null) {
            ownCallbacks.shutdown();
        }
    }
}

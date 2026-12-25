package com.monindo.protocol.s7comm.client.plus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7CertificateException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PasswordException;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.client.ClientThreads;
import com.monindo.protocol.s7comm.client.FakePlusCpu;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.kb.Requirement;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import com.monindo.protocol.s7comm.wire.PlusWire;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.security.KeyStore;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** How the S7comm-plus client connects: address, delay, certificate and password. */
@Timeout(60)
class S7PlusConnectionTest {

    private FakePlusCpu cpu;
    private S7PlusClient client;

    @BeforeEach
    void start() throws Exception {
        cpu = new FakePlusCpu();
        client = cpu.client().build();
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        cpu.close();
    }

    private void rebuild(S7PlusClient.Builder b) {
        client.close();
        client = b.build();
    }

    private static <T> T get(CompletionStage<T> stage) {
        try {
            return stage.toCompletableFuture().orTimeout(20, TimeUnit.SECONDS).join();
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : e;
        }
    }

    private static <E extends S7Exception> E failure(Class<E> type, CompletionStage<?> stage) {
        try {
            get(stage);
        } catch (S7Exception e) {
            assertThat(e).isInstanceOf(type);
            return type.cast(e);
        }
        throw new AssertionError("no failure");
    }

    private S7PlusClient.Builder unknown() {
        return S7PlusClient.builder("127.0.0.1").port(cpu.port());
    }

    private long count(int function) {
        return cpu.requests.stream().filter(q -> q.function() == function).count();
    }

    @Test
    void asksForTheAddressForEachConnection() {
        AtomicInteger asked = new AtomicInteger();
        client.close();
        client = S7PlusClient.builder("plc.invalid").port(cpu.port()).trustCertificate(FakePlusCpu.pin())
                .addressResolver(host -> {
                    assertThat(host).isEqualTo("plc.invalid");
                    if (asked.incrementAndGet() == 2) {
                        throw new UnknownHostException(host);
                    }
                    return InetAddress.getLoopbackAddress();
                }).build();
        get(client.connect());
        get(client.disconnect());
        assertThat(failure(S7Exception.class, client.connect()).delivery()).isEqualTo(Delivery.NOT_SENT);
        get(client.connect());
        assertThat(asked).hasValue(3);
    }

    @Test
    void waitsAfterAFailureAndConnectDoesNot() {
        cpu.answerFunction = Ids.ERROR;
        rebuild(cpu.client().reconnectDelay(Duration.ofSeconds(30), Duration.ofMinutes(1)).reconnectJitter(0));
        failure(S7Exception.class, client.read("Tank.level"));
        int before = cpu.requests.size();
        ConnectionClosedException e = failure(ConnectionClosedException.class, client.read("Tank.level"));
        assertThat(e).hasMessageContaining("reconnectDelay");
        assertThat(e.delivery()).isEqualTo(Delivery.NOT_SENT);
        assertThat(cpu.requests).hasSize(before);
        cpu.answerFunction = 0;
        get(client.connect());
        assertThat(get(client.read("Tank.level"))).isEqualTo(S7Value.real(12.5f));
        S7PlusClient.Builder b = unknown();
        assertThatThrownBy(() -> b.reconnectDelay(Duration.ofSeconds(2), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> b.reconnectJitter(2)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sharesItsThreads() {
        try (ClientThreads threads = ClientThreads.create()) {
            client.close();
            client = cpu.client().threads(threads).build();
            S7PlusClient other = cpu.client().threads(threads).build();
            assertThat(get(client.read("Tank.count"))).isEqualTo(S7Value.int16(-7));
            assertThat(get(other.read("Tank.count"))).isEqualTo(S7Value.int16(-7));
            other.close();
            assertThat(get(client.read("Tank.count"))).isEqualTo(S7Value.int16(-7));
        }
        // The end of the threads closed the client.
        failure(ConnectionClosedException.class, client.connect());
    }

    @Test
    @Requirement("REQ-PLUS-004")
    void givesTheCertificateOfAFailure() {
        rebuild(unknown());
        S7CertificateException e = failure(S7CertificateException.class, client.connect());
        assertThat(e.reason()).isEqualTo(S7CertificateException.Reason.NOT_TRUSTED_YET);
        assertThat(e.sha256()).isEqualTo(FakePlusCpu.pin());
        assertThat(e.expectedSha256()).isEmpty();
        assertThat(e.delivery()).isEqualTo(Delivery.NOT_SENT);
        rebuild(unknown().trustCertificate("ab".repeat(32)));
        e = failure(S7CertificateException.class, client.connect());
        assertThat(e.reason()).isEqualTo(S7CertificateException.Reason.ANOTHER_THAN_TRUSTED);
        assertThat(e.expectedSha256()).contains("ab".repeat(32));
    }

    @Test
    @Requirement("REQ-PLUS-004")
    void tellsWhyAnAuthorityDoesNotHelp() throws Exception {
        KeyStore authority = KeyStore.getInstance("PKCS12");
        authority.load(null, null);
        authority.setCertificateEntry("cpu", PlusWire.keys().getCertificate("cpu"));
        rebuild(S7PlusClient.builder("localhost").port(cpu.port()).trustStore(authority));
        assertThat(failure(S7CertificateException.class, client.connect()).reason())
                .isEqualTo(S7CertificateException.Reason.WRONG_HOST);
        KeyStore another = KeyStore.getInstance("PKCS12");
        another.load(null, null);
        java.security.cert.X509Certificate root = java.util.Arrays.stream(roots()).findFirst().orElseThrow();
        another.setCertificateEntry("another", root);
        rebuild(unknown().trustStore(another));
        S7CertificateException e = failure(S7CertificateException.class, client.connect());
        assertThat(e.reason()).isEqualTo(S7CertificateException.Reason.NOT_SIGNED_BY_AUTHORITY);
        assertThat(e.sha256()).isEqualTo(FakePlusCpu.pin());
    }

    /** The authorities that Java trusts: none of them signed the certificate of the CPU. */
    private static java.security.cert.X509Certificate[] roots() throws Exception {
        javax.net.ssl.TrustManagerFactory f = javax.net.ssl.TrustManagerFactory
                .getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
        f.init((KeyStore) null);
        return ((javax.net.ssl.X509TrustManager) f.getTrustManagers()[0]).getAcceptedIssuers();
    }

    @Test
    void readsTheCertificateAndTrustsNothing() {
        cpu.protection = 3;
        rebuild(unknown().password(FakePlusCpu.PASSWORD.toCharArray()));
        CpuCertificate c = get(client.readCertificate());
        assertThat(c.sha256()).isEqualTo(FakePlusCpu.pin());
        assertThat(c.notBefore()).isBefore(c.notAfter());
        assertThat(client.isConnected()).isFalse();
        assertThat(cpu.requests).allMatch(q -> q.function() == Ids.INIT_SSL);
        assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_REFUSED)).isZero();
        failure(S7CertificateException.class, client.connect());
        rebuild(cpu.client());
        SessionInfo i = get(client.connect());
        assertThat(i.certificate().orElseThrow().sha256()).isEqualTo(get(client.readCertificate()).sha256());
        cpu.withTls = false;
        failure(S7Exception.class, client.readCertificate());
    }

    @Test
    @Requirement("REQ-PLUS-017")
    void aWrongPasswordStaysWrong() {
        cpu.protection = 4;
        rebuild(cpu.client().password("wrong".toCharArray()));
        assertThat(failure(S7PasswordException.class, client.connect()).reason()).isEqualTo(S7PasswordException.Reason.WRONG);
        get(client.disconnect());
        assertThat(failure(S7PasswordException.class, client.connect()).reason()).isEqualTo(S7PasswordException.Reason.WRONG);
        assertThat(failure(S7PasswordException.class, client.read("Tank.level")).reason())
                .isEqualTo(S7PasswordException.Reason.WRONG);
        assertThat(count(Ids.SET_VARIABLE)).isEqualTo(1);
        rebuild(cpu.client().credentials("operator", "x".toCharArray()));
        assertThat(failure(S7PasswordException.class, client.connect()).reason())
                .isEqualTo(S7PasswordException.Reason.NO_USERS_IN_FIRMWARE);
        cpu.device = "1;6ES7 512-1CK01-0AB0;V2.1";
        assertThat(failure(S7PasswordException.class, client.connect()).reason())
                .isEqualTo(S7PasswordException.Reason.FORM_UNKNOWN);
        assertThat(count(Ids.SET_VARIABLE)).isEqualTo(1);
    }

    @Test
    void accessDeniedAsksForAPassword() {
        cpu.protection = 3;
        get(client.symbols());
        cpu.tamper = (q, a) -> q.function() == Ids.GET_MULTI
                ? PlusRequests.itemsAnswer(java.util.Map.of(), java.util.Map.of(1, new ReturnValue(ReturnValue.DENIED)))
                : q.function() == Ids.SET_MULTI && PlusRequests.asked(q.body(), true).object() == 0
                ? PlusRequests.itemsAnswer(null, java.util.Map.of(1, new ReturnValue(ReturnValue.DENIED))) : a;
        SymbolResult r = get(client.readAll(List.of("Tank.count"))).get(0);
        assertThat(((S7PasswordException) r.failure().orElseThrow()).reason()).isEqualTo(S7PasswordException.Reason.MISSING);
        assertThat(failure(S7PasswordException.class, client.write("Tank.count", S7Value.int16(1))).delivery())
                .isEqualTo(Delivery.ANSWERED);
        // It is no sign of another program.
        assertThat(count(Ids.EXPLORE)).isEqualTo(2);
    }
}

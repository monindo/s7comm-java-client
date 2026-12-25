package com.monindo.protocol.s7comm.client.plus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.CpuState;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PlusErrorException;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.SessionSecurity;
import com.monindo.protocol.s7comm.TextLengthException;
import com.monindo.protocol.s7comm.client.FakePlusCpu;
import com.monindo.protocol.s7comm.client.internal.Core;
import com.monindo.protocol.s7comm.client.internal.PlusSession;
import com.monindo.protocol.s7comm.client.internal.PlusVariables;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.kb.Requirement;
import com.monindo.protocol.s7comm.plus.CpuKeyPair;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.PlusMessage;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.transport.EventLoop;
import com.monindo.protocol.s7comm.wire.PlusWire;
import java.net.InetAddress;
import java.security.KeyStore;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The S7comm-plus client against a scripted CPU. */
@Timeout(60)
class S7PlusClientTest {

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

    private static <T> T get(CompletionStage<T> stage) {
        try {
            return stage.toCompletableFuture().orTimeout(20, TimeUnit.SECONDS).join();
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : e;
        }
    }

    private static PlusLimits limits(Duration request, int queued, int symbols) {
        PlusLimits d = PlusLimits.defaults();
        return new PlusLimits(request, request, d.connectTimeout(), 1 << 20, queued, symbols, d.browseStep(),
                d.subscriptions(), d.quietCheck());
    }

    private long count(int function) {
        return cpu.requests.stream().filter(q -> q.function() == function).count();
    }

    private void rebuild(S7PlusClient.Builder b) {
        client.close();
        client = b.build();
    }

    @Test
    @Requirement({"REQ-PLUS-002", "REQ-PLUS-003", "REQ-PLUS-006"})
    void opensASession() {
        SessionInfo i = get(client.connect());
        assertThat(i.device()).isEqualTo("1;6ES7 512-1CK01-0AB0;V2.9");
        assertThat(i.hasProject()).isTrue();
        assertThat(i.access()).isEqualTo(SessionInfo.Access.FULL);
        assertThat(i.tlsVersion()).isEqualTo("TLSv1.3");
        assertThat(i.certificateSha256()).isEqualTo(FakePlusCpu.pin());
        assertThat(client.statistics().count(DiagnosticEvent.Type.CONNECTION_OPENED)).isEqualTo(1);
    }

    @Test
    @Requirement({"REQ-PLUS-004"})
    void refusesAnUnknownCertificateAndTellsItsHash() {
        rebuild(S7PlusClient.builder("127.0.0.1").port(cpu.port()));
        assertThatThrownBy(() -> get(client.connect())).isInstanceOf(S7Exception.class)
                .hasMessageContaining(FakePlusCpu.pin()).hasMessageContaining("trustCertificate");
        rebuild(S7PlusClient.builder("127.0.0.1").port(cpu.port()).trustCertificate("AB:".repeat(31) + "AB"));
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("another certificate");
        assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_REFUSED)).isEqualTo(1);
        // Nothing but the start of TLS left the client.
        assertThat(cpu.requests).allMatch(q -> q.function() == Ids.INIT_SSL);
    }

    @Test
    @Requirement({"REQ-PLUS-004"})
    void trustsAnAuthorityAndTheNameOfTheHost() throws Exception {
        KeyStore authority = KeyStore.getInstance("PKCS12");
        authority.load(null, null);
        authority.setCertificateEntry("cpu", PlusWire.keys().getCertificate("cpu"));
        rebuild(S7PlusClient.builder("127.0.0.1").port(cpu.port()).trustStore(authority));
        get(client.connect());
        rebuild(S7PlusClient.builder("localhost").port(cpu.port()).trustStore(authority));
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("localhost");
        rebuild(S7PlusClient.builder("localhost").port(cpu.port()).trustStore(authority).verifyHost(false));
        get(client.connect());
        KeyStore empty = KeyStore.getInstance("PKCS12");
        assertThatThrownBy(() -> S7PlusClient.builder("x").trustStore(empty)).hasMessageContaining("not loaded");
        empty.load(null, null);
        assertThatThrownBy(() -> S7PlusClient.builder("x").trustStore(empty)).hasMessageContaining("no certificate");
    }

    @Test
    @Requirement({"REQ-PLUS-005"})
    void refusesACpuWithoutTls() {
        cpu.withTls = false;
        assertThatThrownBy(() -> get(client.connect())).isInstanceOf(S7Exception.class).hasMessageContaining("weakestSecurity");
        cpu.withTls = true;
        cpu.answerFunction = Ids.ERROR;
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("does not offer S7comm-plus over TLS");
    }

    @Test
    @Requirement({"REQ-PLUS-014", "REQ-PLUS-021"})
    void listsTheVariables() {
        assertThat(get(client.dataBlocks())).containsExactly(new DataBlock(1, "Tank", true), new DataBlock(2, "Line 1", true),
                new DataBlock(3, "Old", false));
        assertThat(get(client.symbols("Tank"))).extracting(Symbol::name)
                .containsExactly("Tank.level", "Tank.count", "Tank.valve", "Tank.name", "Tank.gone", "Tank.spare");
        assertThat(get(client.symbols())).extracting(Symbol::name).contains("\"Line 1\".counts", "\"Line 1\".motor[2].speed",
                "Start").hasSize(10);
        Symbol counts = get(client.symbol("Line 1.counts"));
        assertThat(counts.typeText()).isEqualTo("Array[1..120] of INT");
        assertThat(counts.count()).isEqualTo(120);
        assertThat(get(client.symbol("Tank.name")).typeText()).isEqualTo("STRING[8]");
        assertThatThrownBy(() -> get(client.symbols("Pump"))).isInstanceOf(S7SymbolException.class);
        assertThat(count(Ids.EXPLORE)).isEqualTo(2);
        client.forgetSymbols();
        get(client.symbols());
        assertThat(count(Ids.EXPLORE)).isEqualTo(4);
        rebuild(cpu.client().limits(limits(Duration.ofSeconds(5), 10, 3)));
        assertThatThrownBy(() -> get(client.symbols())).isInstanceOf(OverloadException.class)
                .hasMessageContaining("listedSymbols");
    }

    @Test
    @Requirement({"REQ-PLUS-011", "REQ-PLUS-013", "REQ-PLUS-038"})
    void readsByName() {
        assertThat(get(client.read("Tank.level")).asDouble()).isEqualTo(12.5);
        assertThat(get(client.read("Tank.name")).asText()).isEqualTo("water");
        long before = count(Ids.GET_MULTI);
        List<SymbolResult> l = get(client.readAll(List.of("Tank.count", "Line 1.counts", "Tank.gone", "Start")));
        assertThat(l.get(0).value()).isEqualTo(S7Value.int16(-7));
        assertThat(l.get(1).value().elements()).hasSize(120).startsWith(0L, 1L).endsWith(119L);
        assertThat(l.get(2).isSuccess()).isFalse();
        assertThatThrownBy(() -> l.get(2).value()).isInstanceOf(S7PlusErrorException.class).hasMessageContaining("Tank.gone");
        assertThat(l.get(2).failure()).isPresent();
        assertThat(l.get(3).value().asBoolean()).isFalse();
        assertThat(l.get(0).name()).isEqualTo("Tank.count");
        assertThat(l.get(0)).hasToString("SymbolResult[Tank.count, success]");
        assertThat(l.get(2).toString()).contains("Tank.gone");
        // 123 values, at most 50 in a request, and one for the types of the blocks: Tank.gone can come from another program.
        assertThat(count(Ids.GET_MULTI) - before).isEqualTo(4);
        assertThatThrownBy(() -> get(client.read("Tank.nothing"))).isInstanceOf(S7SymbolException.class);
        assertThatThrownBy(() -> get(client.read("Tank.gone"))).isInstanceOf(S7PlusErrorException.class);
    }

    @Test
    @Requirement({"REQ-PLUS-012"})
    void writesByName() {
        rebuild(cpu.client().allowSplitWrites(true).allowUncheckedWrites(true));
        get(client.write("Tank.level", S7Value.real(3f)));
        assertThat(get(client.read("Tank.level")).asDouble()).isEqualTo(3.0);
        get(client.write("Tank.name", S7Value.of(S7Type.STRING, "oil")));
        assertThat(get(client.read("Tank.name")).asText()).isEqualTo("oil");
        S7Value many = S7Value.of(S7Type.INT, java.util.Collections.nCopies(120, 5));
        get(client.write("Line 1.counts", many));
        assertThat(get(client.read("Line 1.counts"))).isEqualTo(many);
        assertThatThrownBy(() -> get(client.write("Tank.level", S7Value.int16(1)))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("REAL");
        assertThatThrownBy(() -> get(client.write("Line 1.counts", S7Value.int16(1)))).hasMessageContaining("Array[1..120]");
        assertThatThrownBy(() -> get(client.write("Tank.name", S7Value.of(S7Type.STRING, "much too long"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> get(client.write("Tank.gone", S7Value.int16(1)))).isInstanceOf(S7PlusErrorException.class);
    }

    private void memory(int start, String hex) {
        S7Data d = S7Data.ofHex(hex);
        cpu.values.put(ItemAddress.octets(Ids.DATA_BLOCK + 1, start, d.length()), PlusValue.blob(d));
    }

    @Test
    void aTextOfAnotherLengthIsRefused() {
        memory(20, "0a00");
        memory(21, "00000000");
        S7Value xyz = S7Value.string("xyz");
        get(client.connect()); // It writes once to open the session.
        long writes = count(Ids.SET_MULTI);
        assertThatThrownBy(() -> get(client.write(S7Address.parse("DB1.DBB20:STRING"), xyz)))
                .isInstanceOf(TextLengthException.class).hasMessageContaining("254");
        assertThat(count(Ids.SET_MULTI)).isEqualTo(writes);
        get(client.write(S7Address.parse("DB1.DBB20:STRING[10]"), xyz));
        assertThat(cpu.values.get(ItemAddress.octets(Ids.DATA_BLOCK + 1, 21, 4)).asOctets().hex()).isEqualTo("0378797a");
        assertThatThrownBy(() -> client.write(S7Address.parse("DB1.DBB20:STRING[200][8]"),
                S7Value.of(S7Type.STRING, java.util.Collections.nCopies(8, "x".repeat(200)))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("one by one");
    }

    @Test
    @Requirement({"REQ-PLUS-016"})
    void addresses() {
        assertThat(get(client.read(S7Address.parse("DB1.DBW4"))).asLong()).isEqualTo(0x1234);
        get(client.write(S7Address.parse("DB1.DBW4"), S7Value.of(S7Type.WORD, 7)));
        assertThat(get(client.read(S7Address.parse("DB1.DBW4"))).asLong()).isEqualTo(7);
        assertThatThrownBy(() -> get(client.read(S7Address.parse("DB1.DBW6")))).isInstanceOf(S7PlusErrorException.class);
        assertThatThrownBy(() -> get(client.read(S7Address.parse("MW6")))).isInstanceOf(S7PlusErrorException.class);
        assertThatThrownBy(() -> get(client.read(S7Address.parse("QB0")))).isInstanceOf(S7PlusErrorException.class);
        assertThatThrownBy(() -> get(client.read(S7Address.parse("IB0")))).isInstanceOf(S7PlusErrorException.class);
        assertThatThrownBy(() -> client.read(S7Address.parse("T1"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.write(S7Address.parse("DB1.DBX0.1"), S7Value.bool(true)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("by its name");
        cpu.tamper = (q, a) -> q.function() == Ids.GET_MULTI
                ? PlusRequests.itemsAnswer(java.util.Map.of(1, PlusValue.blob(S7Data.ofHex("01"))), java.util.Map.of()) : a;
        assertThatThrownBy(() -> get(client.read(S7Address.parse("DB1.DBW4")))).isInstanceOf(MalformedMessageException.class);
    }

    @Test
    @Requirement({"REQ-PLUS-022"})
    void servicesOfTheCpu() {
        assertThat(get(client.cpuState())).isEqualTo(CpuState.RUN);
        get(client.stop());
        assertThat(get(client.cpuState())).isEqualTo(CpuState.STOP);
        get(client.start());
        assertThat(get(client.cpuState())).isEqualTo(CpuState.RUN);
        assertThat(get(client.identity()).firmware()).isEqualTo("2.9.4");
        assertThat(get(client.readClock())).isEqualTo(Instant.ofEpochSecond(1, 500_000_000));
        get(client.setClock(Instant.parse("2026-12-24T00:00:00Z")));
        assertThatThrownBy(() -> client.setClock(Instant.EPOCH.minusSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        cpu.tamper = (q, a) -> PlusRequests.resultAnswer(ReturnValue.DENIED);
        assertThatThrownBy(() -> get(client.stop())).isInstanceOf(S7PlusErrorException.class);
        assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(S7PlusErrorException.class);
        cpu.tamper = (q, a) -> PlusRequests.exploredAnswer(1, 2, List.of());
        assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(MalformedMessageException.class);
    }

    @Test
    @Requirement({"REQ-PLUS-017"})
    void password() {
        cpu.protection = 3;
        assertThat(get(client.connect()).access()).isEqualTo(SessionInfo.Access.HMI);
        rebuild(cpu.client().password(FakePlusCpu.PASSWORD.toCharArray()));
        assertThat(get(client.connect()).access()).isEqualTo(SessionInfo.Access.FULL);
    }

    @Test
    @Requirement({"REQ-PLUS-017", "REQ-PLUS-018"})
    void aRefusedPasswordIsNotSentAgain() {
        cpu.protection = 4;
        rebuild(cpu.client().password("wrong".toCharArray()));
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("does not send it again");
        }
        assertThat(count(Ids.SET_VARIABLE)).isEqualTo(1);
        rebuild(cpu.client().credentials("operator", "x".toCharArray()));
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("no user names");
        cpu.device = "1;6ES7 512-1CK01-0AB0;V2.1";
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("no known password form");
        assertThat(count(Ids.SET_VARIABLE)).isEqualTo(1);
        cpu.device = "1;6ES7 512-1CK01-0AB0;V3.1";
        if (Runtime.version().feature() < 25) {
            assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("Java 25");
        }
        cpu.tamper = (q, a) -> q.function() == Ids.GET_ATTRIBUTE ? PlusRequests.resultAnswer(ReturnValue.NO_OBJECT) : a;
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("does not tell its protection level");
    }

    @Test
    @Requirement({"REQ-PLUS-019"})
    void subscription() throws Exception {
        LinkedBlockingQueue<SymbolResult> got = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<S7Exception> lost = new LinkedBlockingQueue<>();
        SymbolListener listener = new SymbolListener() {
            @Override
            public void changed(SymbolResult r) {
                got.add(r);
            }

            @Override
            public void failed(S7Exception failure) {
                lost.add(failure);
            }
        };
        SymbolSubscription s = get(client.subscribe(List.of("Tank.count", "Tank.gone"), Duration.ofMillis(100), listener));
        assertThat(got.poll(5, TimeUnit.SECONDS).value()).isEqualTo(S7Value.int16(-7));
        assertThat(got.poll(5, TimeUnit.SECONDS).isSuccess()).isFalse();
        for (int i = 0; i < 300; i++) {
            get(client.write("Tank.count", S7Value.int16(i)));
            cpu.publish(1);
            assertThat(got.poll(5, TimeUnit.SECONDS).value()).isEqualTo(S7Value.int16(i));
        }
        assertThat(cpu.credit).isNotEqualTo(10);
        cpu.publish(1); // The same value: nothing to tell.
        cpu.cut();
        assertThat(lost.poll(5, TimeUnit.SECONDS)).isInstanceOf(ConnectionClosedException.class);
        assertThat(got.poll(5, TimeUnit.SECONDS).value()).isEqualTo(S7Value.int16(299));
        assertThat(got.poll(5, TimeUnit.SECONDS).isSuccess()).isFalse();
        s.close();
        s.close();
        get(client.read("Tank.level"));
        assertThat(count(Ids.DELETE_OBJECT)).isEqualTo(1);
        assertThatThrownBy(() -> client.subscribe(List.of(), Duration.ofMillis(100), listener))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.subscribe(List.of("x"), Duration.ofMillis(1), listener))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aLostConnectionFailsTheRequestAndTheNextOneConnects() {
        get(client.read("Tank.level"));
        cpu.closeOnRequest = true;
        assertThatThrownBy(() -> get(client.read("Tank.level"))).isInstanceOf(ConnectionClosedException.class);
        cpu.closeOnRequest = false;
        assertThat(get(client.read("Tank.level")).asDouble()).isEqualTo(12.5);
        // A write is never sent twice.
        assertThat(count(Ids.SET_MULTI)).isEqualTo(2); // The setup of two sessions.
    }

    @Test
    @Requirement({"REQ-PLUS-021"})
    void timeoutsAndTheQueue() {
        rebuild(cpu.client().limits(limits(Duration.ofMillis(300), 2, 100)));
        get(client.connect());
        cpu.tamper = (q, a) -> q.function() == Ids.GET_ATTRIBUTE ? null : a;
        List<CompletionStage<Instant>> l = List.of(client.readClock(), client.readClock(), client.readClock(),
                client.readClock());
        assertThatThrownBy(() -> get(l.get(3))).isInstanceOf(OverloadException.class).hasMessageContaining("queuedRequests");
        assertThatThrownBy(() -> get(l.get(0))).isInstanceOf(S7TimeoutException.class).hasMessageContaining("requestTimeout");
        cpu.tamper = (q, a) -> q.function() == Ids.EXPLORE ? null : a;
        get(client.connect()); // At once: another request waits for the reconnect delay.
        assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(S7TimeoutException.class)
                .hasMessageContaining("browseTimeout");
    }

    @Test
    @Requirement({"REQ-PLUS-008"})
    void whatNobodyAskedForDoesNoHarm() throws Exception {
        get(client.connect());
        cpu.send(new com.monindo.protocol.s7comm.plus.Notification(1, 1, 1, java.util.Map.of(), List.of()).encode(5));
        cpu.send(S7Data.ofHex("320000054c0000fff000" + "00"));
        cpu.before = S7Data.ofHex("72fe0010" + "00".repeat(16));
        assertThat(get(client.cpuState())).isEqualTo(CpuState.RUN);
        assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_UNEXPECTED)).isEqualTo(2);
        assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_UNMATCHED)).isEqualTo(1);
    }

    @Test
    void theEndOfTheSessionTellsTheReason() {
        get(client.connect());
        cpu.before = S7Data.ofHex("72fe0028" + "00".repeat(16) + "0000001700000001" + "00009d7100000009" + "8020ab001992ff9c"
                + "00000000" + "00000000").slice(0, 44);
        assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(S7PlusErrorException.class)
                .hasMessageContaining("continue the session");
    }

    @Test
    void brokenMessagesEndTheConnection() {
        get(client.connect());
        cpu.before = S7Data.ofHex("73010000");
        assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(MalformedMessageException.class);
        assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_MALFORMED)).isEqualTo(1);
        get(client.connect());
        cpu.answerFunction = Ids.EXPLORE;
        assertThatThrownBy(() -> get(client.readClock())).isInstanceOf(MalformedMessageException.class);
        cpu.answerFunction = 0;
        get(client.connect());
        cpu.answerFunction = Ids.ERROR;
        assertThatThrownBy(() -> get(client.readClock())).isInstanceOf(S7PlusErrorException.class);
        cpu.answerFunction = 0;
        assertThat(get(client.cpuState())).isEqualTo(CpuState.RUN);
    }

    @Test
    void aClosedClientRefuses() {
        get(client.connect());
        client.close();
        client.close();
        client.forgetSymbols();
        assertThatThrownBy(() -> get(client.connect())).isInstanceOf(ConnectionClosedException.class);
        S7PlusClient nobody = S7PlusClient.builder("127.0.0.1").port(1).build();
        assertThatThrownBy(() -> get(nobody.connect())).isInstanceOf(ConnectionClosedException.class);
        nobody.close();
    }

    @Test
    void argumentsAreChecked() {
        assertThatThrownBy(() -> S7PlusClient.builder(" ")).isInstanceOf(IllegalArgumentException.class);
        S7PlusClient.Builder b = S7PlusClient.builder("x");
        assertThatThrownBy(() -> b.port(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> b.trustCertificate("abcd")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> b.password(new char[0])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limits(Duration.ZERO, 1, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limits(Duration.ofSeconds(1), 0, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(new Symbol("x", S7Type.INT, 0, List.of(new Symbol.Dimension(0, 2), new Symbol.Dimension(-1, 3))).typeText())
                .isEqualTo("Array[0..1, -1..1] of INT");
    }

    private S7PlusClient.Builder old() {
        return S7PlusClient.builder("127.0.0.1").port(cpu.port()).weakestSecurity(SessionSecurity.SESSION_KEY);
    }

    private void withoutTls(int family, String device) {
        cpu.withTls = false;
        cpu.device = device;
        cpu.pair = CpuKeyPair.generate(family);
        cpu.keyName = cpu.pair.key().name();
    }

    @ParameterizedTest
    @CsvSource({"0,1;6ES7 512-1CK01-0AB0;V2.1", "1,1;6ES7 215-1AG40-0XB0;V4.2"})
    @Requirement({"REQ-PLUS-023", "REQ-PLUS-024", "REQ-PLUS-025", "REQ-PLUS-028"})
    void aSessionWithASessionKey(int family, String device) throws Exception {
        withoutTls(family, device);
        rebuild(old().cpuPublicKey(cpu.pair.key().text()));
        SessionInfo i = get(client.connect());
        assertThat(i.security()).isEqualTo(SessionSecurity.SESSION_KEY);
        assertThat(i.tlsVersion() + i.certificateSha256()).isEmpty();
        assertThat(i.access()).isEqualTo(SessionInfo.Access.FULL);
        assertThat(get(client.read("Tank.level"))).isEqualTo(S7Value.real(12.5f));
        assertThat(get(client.read("\"Line 1\".counts")).count()).isEqualTo(120);
        get(client.write("Tank.level", S7Value.real(3)));
        assertThat(get(client.read("Tank.level"))).isEqualTo(S7Value.real(3));
        BlockingQueue<SymbolResult> changes = new LinkedBlockingQueue<>();
        get(client.subscribe(List.of("Tank.count"), Duration.ofMillis(100), changes::add));
        assertThat(changes.poll(10, TimeUnit.SECONDS)).isNotNull();
        List<FakePlusCpu.SetupFrame> f = List.copyOf(cpu.frames);
        assertThat(f.subList(0, 3)).containsExactly(new FakePlusCpu.SetupFrame(1, Ids.INIT_SSL),
                new FakePlusCpu.SetupFrame(1, Ids.CREATE_OBJECT), new FakePlusCpu.SetupFrame(2, Ids.SET_MULTI));
        assertThat(f.subList(3, f.size())).allMatch(x -> x.version() == 3);
        assertThat(count(Ids.SET_VARIABLE)).isEqualTo(family == 0 ? 1 : 0);
        PlusMessage level = cpu.requests.stream().filter(q -> q.function() == Ids.GET_ATTRIBUTE).findFirst().orElseThrow();
        assertThat(PlusRequests.integrity(level) - level.sequence()).isEqualTo(family);
        PlusMessage write = cpu.requests.stream().filter(q -> q.function() == Ids.SET_MULTI).skip(1).findFirst().orElseThrow();
        PlusMessage activation = cpu.requests.stream().filter(q -> q.function() == Ids.SET_VARIABLE).findFirst().orElse(null);
        assertThat(PlusRequests.integrity(write) - write.sequence())
                .isEqualTo(activation == null ? 1 : activation.sequence() + 1);
        // The next connection goes there directly.
        cpu.cut();
        cpu.requests.clear();
        CpuState state = null;
        while (state == null) {
            try {
                state = get(client.cpuState());
            } catch (ConnectionClosedException e) {
                assertThat(cpu.requests).isEmpty(); // This request met the end of the connection.
            }
        }
        assertThat(count(Ids.INIT_SSL)).isZero();
    }

    @Test
    @Requirement({"REQ-PLUS-027"})
    void looksForThePublicKey() {
        withoutTls(0, "1;6ES7 512-1CK01-0AB0;V2.1");
        rebuild(old());
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining(cpu.keyName).hasMessageContaining("cpuPublicKey");
        rebuild(old().weakestSecurity(SessionSecurity.NONE));
        assertThat(get(client.connect()).security()).isEqualTo(SessionSecurity.NONE);
        // Without a name for its key, the client tries those that it has.
        cpu.keyName = "00";
        cpu.requests.clear();
        rebuild(old().cpuPublicKey(CpuKeyPair.generate(0).key().text()).cpuPublicKey(cpu.pair.key().text()));
        assertThat(get(client.connect()).security()).isEqualTo(SessionSecurity.SESSION_KEY);
        assertThat(count(Ids.CREATE_OBJECT)).isEqualTo(2);
        cpu.keyName = null;
        cpu.requests.clear();
        rebuild(old());
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("refused every known public key");
        assertThat(count(Ids.CREATE_OBJECT)).isGreaterThan(5);
        cpu.device = "";
        rebuild(old());
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("does not tell which public key");
        assertThatThrownBy(() -> old().cpuPublicKey("x")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @Requirement({"REQ-PLUS-005", "REQ-PLUS-029"})
    void aSessionWithoutProtectionNeedsPermissionAndGetsNoPassword() {
        cpu.withTls = false;
        rebuild(old());
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("weakestSecurity(NONE)");
        rebuild(old().weakestSecurity(SessionSecurity.NONE));
        assertThat(get(client.connect()).security()).isEqualTo(SessionSecurity.NONE);
        assertThat(get(client.read("Tank.level"))).isEqualTo(S7Value.real(12.5f));
        get(client.write("Tank.level", S7Value.real(3)));
        assertThat(cpu.frames.get(cpu.frames.size() - 1).version()).isEqualTo(1);
        cpu.protection = 3;
        rebuild(old().weakestSecurity(SessionSecurity.NONE).password(FakePlusCpu.PASSWORD.toCharArray()));
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("everybody on the network");
        assertThat(count(Ids.SET_VARIABLE)).isZero();
    }

    @Test
    @Requirement({"REQ-PLUS-005"})
    void neverFallsBackAfterTlsOrAWrongCertificate() throws Exception {
        rebuild(cpu.client().weakestSecurity(SessionSecurity.NONE));
        assertThat(get(client.connect()).security()).isEqualTo(SessionSecurity.TLS);
        cpu.withTls = false;
        cpu.cut();
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(S7Exception.class);
        }
        cpu.withTls = true;
        cpu.requests.clear();
        rebuild(old().weakestSecurity(SessionSecurity.NONE));
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("trustCertificate");
        assertThat(cpu.requests).allMatch(q -> q.function() == Ids.INIT_SSL);
    }

    @ParameterizedTest
    @CsvSource({"0,1;6ES7 512-1CK01-0AB0;V2.1", "1,1;6ES7 215-1AG40-0XB0;V4.2"})
    @Requirement({"REQ-PLUS-029"})
    void thePasswordGoesInItsBox(int family, String device) {
        withoutTls(family, device);
        cpu.protection = 3;
        rebuild(old().cpuPublicKey(cpu.pair.key().text()).password(FakePlusCpu.PASSWORD.toCharArray()));
        assertThat(get(client.connect()).access()).isEqualTo(SessionInfo.Access.FULL);
        cpu.protection = 3;
        rebuild(old().cpuPublicKey(cpu.pair.key().text()).password("wrong".toCharArray()));
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("does not send it again");
        }
        assertThat(count(Ids.SET_ATTRIBUTE)).isEqualTo(2);
        cpu.openingCode = 17;
        rebuild(old().cpuPublicKey(cpu.pair.key().text()).password("wrong".toCharArray()));
        assertThat(get(client.connect()).access()).isEqualTo(SessionInfo.Access.HMI);
        cpu.openingCode = 0;
        rebuild(old().cpuPublicKey(cpu.pair.key().text()).credentials("operator", "x".toCharArray()));
        assertThatThrownBy(() -> get(client.connect())).hasMessageContaining("no user names");
        assertThat(count(Ids.SET_ATTRIBUTE)).isEqualTo(2);
    }

    /** A session of its own, because the renewal has no public setting. */
    private PlusSession session(Core core, Duration renewal) {
        return new PlusSession(core, new PlusSession.Settings("127.0.0.1", cpu.port(), InetAddress::getByName, "SIMATIC-ROOT-HMI",
                () -> PlusWire.engine(true), "", null, PlusLimits.defaults(), SessionSecurity.SESSION_KEY,
                List.of(cpu.pair.key()), renewal, new PlusSession.Delay(Duration.ZERO, Duration.ZERO, 0)));
    }

    private long renewals() {
        return cpu.requests.stream().filter(q -> q.function() == Ids.SET_VARIABLE
                && PlusRequests.single(q.body(), true).attribute() == Ids.SECURITY).count();
    }

    @Test
    @Requirement({"REQ-PLUS-030"})
    void renewsTheSessionKey() throws Exception {
        withoutTls(0, "1;6ES7 512-1CK01-0AB0;V2.1");
        Diagnostics d = new Diagnostics(e -> {
        }, Runnable::run);
        try (EventLoop loop = EventLoop.start("test", d)) {
            PlusSession s = session(new Core(loop, d, Runnable::run, null), Duration.ofMillis(40));
            PlusVariables v = new PlusVariables(s, true, open -> {
            });
            long end = System.nanoTime() + 10_000_000_000L;
            while (renewals() < 3 && System.nanoTime() < end) {
                assertThat((int) get(s.run(i -> v.state()))).isEqualTo(8);
                loop.execute(() -> s.credit(FakePlusCpu.SUBSCRIPTION, 5));
            }
            assertThat(renewals()).isGreaterThanOrEqualTo(3);
            assertThat(count(Ids.CREATE_OBJECT)).isEqualTo(1);
            // A CPU that refuses keeps its key, and is not asked again.
            cpu.tamper = (q, a) -> q.function() == Ids.SET_VARIABLE
                    && PlusRequests.single(q.body(), true).attribute() == Ids.SECURITY ? null : a;
            loop.execute(s::close);
        }
    }

    @Test
    @Requirement({"REQ-PLUS-030"})
    void aRefusedRenewalIsNotRepeated() throws Exception {
        withoutTls(0, "1;6ES7 512-1CK01-0AB0;V2.1");
        cpu.tamper = (q, a) -> {
            boolean renewal = q.function() == Ids.SET_VARIABLE
                    && PlusRequests.single(q.body(), true).attribute() == Ids.SECURITY;
            if (renewal) {
                throw new IllegalStateException("an S7-1500 ends the session");
            }
            return a;
        };
        Diagnostics d = new Diagnostics(e -> {
        }, Runnable::run);
        try (EventLoop loop = EventLoop.start("test", d)) {
            PlusSession s = session(new Core(loop, d, Runnable::run, null), Duration.ofMillis(40));
            PlusVariables v = new PlusVariables(s, true, open -> {
            });
            long end = System.nanoTime() + 10_000_000_000L;
            int lost = 0;
            while (lost == 0 && System.nanoTime() < end) {
                try {
                    get(s.run(i -> v.state()));
                    lost = count(Ids.CREATE_OBJECT) > 1 ? 1 : 0; // It ended between two requests.
                } catch (ConnectionClosedException e) {
                    lost = 1; // A request waited for the new key.
                }
            }
            for (int i = 0; i < 5; i++) {
                assertThat((int) get(s.run(x -> v.state()))).isEqualTo(8);
                Thread.sleep(30);
            }
            assertThat(renewals()).isEqualTo(1);
            loop.execute(s::close);
        }
    }

    @Test
    @Requirement({"REQ-PLUS-025"})
    void aWrongTagEndsTheSession() throws Exception {
        withoutTls(0, "1;6ES7 512-1CK01-0AB0;V2.1");
        rebuild(old().cpuPublicKey(cpu.pair.key().text()));
        get(client.connect());
        cpu.before = S7Data.ofHex("72030024" + "20" + "00".repeat(35) + "72030000");
        assertThatThrownBy(() -> get(client.cpuState())).isInstanceOf(MalformedMessageException.class)
                .hasMessageContaining("tag");
        get(client.connect());
        assertThat(get(client.cpuState())).isEqualTo(CpuState.RUN);
    }
}

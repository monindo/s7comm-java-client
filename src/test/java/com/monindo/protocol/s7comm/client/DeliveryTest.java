package com.monindo.protocol.s7comm.client;

import static org.assertj.core.api.Assertions.assertThat;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.FailureClass;
import com.monindo.protocol.s7comm.InstallerHint;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Setup;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Which requests can have reached the CPU, and which variables a failure concerns. The CPU counts the jobs. */
@Timeout(30)
class DeliveryTest {

    private static final S7Value ONE = S7Value.of(S7Type.BYTE, 1);
    /** Three variables that need one message each. */
    private static final List<S7Address> LARGE = List.of(S7Address.parse("DB1.DBB0:BYTE[200]"),
            S7Address.parse("DB1.DBB200:BYTE[200]"), S7Address.parse("DB1.DBB400:BYTE[200]"));

    private FakeCpu cpu;

    @BeforeEach
    void start() throws IOException {
        cpu = new FakeCpu();
        cpu.grant = s -> new Setup(1, 1, 240);
    }

    @AfterEach
    void stop() throws IOException {
        cpu.close();
    }

    private S7Client.Builder client(int queued, int requestMillis) {
        return cpu.client().limits(new ClientLimits(8, queued, Duration.ofMillis(requestMillis), Duration.ofSeconds(1), 960,
                10_000));
    }

    private static S7Exception is(CompletionStage<?> stage, Class<? extends S7Exception> type, Delivery delivery,
            FailureClass about) {
        return is((S7Exception) S7ClientTest.failure(stage), type, delivery, about);
    }

    private static S7Exception is(S7Exception e, Class<? extends S7Exception> type, Delivery delivery,
            FailureClass about) {
        assertThat(e).isInstanceOf(type);
        assertThat(e.delivery()).as(e.toString()).isEqualTo(delivery);
        assertThat(e.failureClass()).as(e.toString()).isEqualTo(about);
        return e;
    }

    /** Changes the answer of one number, from 1. */
    private void tamper(int number, UnaryOperator<Pdu> change) {
        AtomicInteger n = new AtomicInteger();
        cpu.tamper = pdu -> n.incrementAndGet() == number ? change.apply(pdu) : pdu;
    }

    private static Pdu error(Pdu p, int error) {
        return new Pdu(p.type(), p.reference(), error, S7Data.empty(), S7Data.empty());
    }

    private Pdu disconnect(Pdu ignored) {
        try {
            cpu.closeConnections();
            return null;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void aTimeoutConcernsTheJobThatWasSent() {
        cpu.tamper = pdu -> null;
        try (S7Client client = client(1, 200).build()) {
            S7ClientTest.get(client.connect());
            CompletionStage<Void> sent = client.write("DB1.DBB0", ONE);
            CompletionStage<Void> queued = client.write("DB1.DBB1", ONE);
            CompletionStage<Void> refused = client.write("DB1.DBB2", ONE);
            is(refused, OverloadException.class, Delivery.NOT_SENT, FailureClass.BOUND);
            is(sent, S7TimeoutException.class, Delivery.UNKNOWN, FailureClass.LINK);
            is(queued, S7Exception.class, Delivery.NOT_SENT, FailureClass.LINK);
            assertThat(cpu.jobs).hasSize(1);
        }
    }

    @Test
    void aJobCanExpireInTheQueue() throws Exception {
        try (S7Client client = client(8, 400).build()) {
            S7ClientTest.get(client.connect());
            cpu.tamper = pdu -> {
                try {
                    Thread.sleep(300); // Slow, but not silent: the connection stays open.
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return pdu;
            };
            List<CompletionStage<Void>> all = List.of(client.write("DB1.DBB0", ONE), client.write("DB1.DBB1", ONE),
                    client.write("DB1.DBB2", ONE));
            S7ClientTest.get(all.get(0));
            is(all.get(1), S7TimeoutException.class, Delivery.UNKNOWN, FailureClass.LINK);
            is(all.get(2), S7Exception.class, Delivery.NOT_SENT, FailureClass.LINK);
            assertThat(cpu.jobs).hasSize(2);
        }
    }

    @Test
    void aLostConnectionConcernsTheJobThatWasSent() {
        cpu.closeOnJob = true;
        try (S7Client client = client(8, 1_000).build()) {
            S7ClientTest.get(client.connect());
            CompletionStage<Void> sent = client.write("DB1.DBB0", ONE);
            CompletionStage<Void> queued = client.write("DB1.DBB1", ONE);
            is(sent, ConnectionClosedException.class, Delivery.UNKNOWN, FailureClass.LINK);
            is(queued, ConnectionClosedException.class, Delivery.NOT_SENT, FailureClass.LINK);
            assertThat(cpu.jobs).hasSize(1);
        }
    }

    @Test
    void closeConcernsTheJobThatWasSent() throws Exception {
        cpu.tamper = pdu -> null;
        S7Client client = client(8, 5_000).build();
        S7ClientTest.get(client.connect());
        CompletionStage<Void> sent = client.write("DB1.DBB0", ONE);
        CompletionStage<Void> queued = client.write("DB1.DBB1", ONE);
        for (int i = 0; i < 500 && cpu.jobs.isEmpty(); i++) {
            Thread.sleep(10);
        }
        client.close();
        is(sent, ConnectionClosedException.class, Delivery.UNKNOWN, FailureClass.LINK);
        is(queued, ConnectionClosedException.class, Delivery.NOT_SENT, FailureClass.LINK);
        is(client.write("DB1.DBB0", ONE), ConnectionClosedException.class, Delivery.NOT_SENT, FailureClass.LINK);
        assertThat(cpu.jobs).hasSize(1);
    }

    @Test
    void nothingIsSentWithoutAConnection() throws Exception {
        int unused;
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            unused = s.getLocalPort();
        }
        try (S7Client client = client(8, 1_000).port(unused).build()) {
            is(client.write("DB1.DBB0", ONE), ConnectionClosedException.class, Delivery.NOT_SENT, FailureClass.LINK);
            List<ReadResult> read = S7ClientTest.get(client.readAll(LARGE));
            assertThat(read).hasSize(3).noneMatch(ReadResult::attempted);
            List<WriteResult> written = S7ClientTest.get(client.writeAll(List.of(WriteRequest.of("DB1.DBB0", ONE),
                    WriteRequest.of("DB1.DBB1", ONE))));
            assertThat(written).hasSize(2).allMatch(w -> w.failure().orElseThrow().delivery() == Delivery.NOT_SENT);
        }
        cpu.confirm = c -> null;
        try (S7Client client = client(8, 1_000).build()) {
            S7Exception e = is(client.write("DB1.DBB0", ONE), ConnectionRefusedException.class, Delivery.NOT_SENT,
                    FailureClass.CONNECTION);
            assertThat(e.hints()).startsWith(InstallerHint.WRONG_RACK_OR_SLOT);
        }
        assertThat(cpu.jobs).isEmpty();
    }

    @Test
    void aRefusalIsAnAnswer() {
        try (S7Client client = client(8, 1_000).build()) {
            assertThat(is(client.write("DB9.DBB0", ONE), S7ItemException.class, Delivery.ANSWERED, FailureClass.ADDRESS)
                    .hints()).contains(InstallerHint.BLOCK_MISSING, InstallerHint.OPTIMIZED_BLOCK);
            cpu.tamper = pdu -> error(pdu, 0x8104);
            assertThat(is(client.write("DB1.DBB0", ONE), S7ErrorException.class, Delivery.ANSWERED, FailureClass.ACCESS)
                    .hints()).containsExactly(InstallerHint.PUT_GET_OFF);
            assertThat(is(client.read("DB1.DBB0"), S7ErrorException.class, Delivery.ANSWERED, FailureClass.ACCESS)
                    .hints()).containsExactly(InstallerHint.PUT_GET_OFF);
            // Another service: the CPU does not have it.
            assertThat(is(client.stop(), S7ErrorException.class, Delivery.ANSWERED, FailureClass.SERVICE).hints())
                    .isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRefusedJobFailsItsVariablesOnly(boolean ranges) {
        tamper(2, pdu -> error(pdu, 0x8500));
        try (S7Client client = client(8, 1_000).rangeReads(ranges).build()) {
            List<ReadResult> r = S7ClientTest.get(client.readAll(LARGE));
            assertThat(r).extracting(ReadResult::isSuccess).containsExactly(true, false, true);
            is(r.get(1).failure().orElseThrow(), S7ErrorException.class, Delivery.ANSWERED, FailureClass.SERVICE);
            assertThat(r.get(1).attempted()).isTrue();
            assertThat(r.get(1).octets()).isEmpty();
            assertThat(r.get(0).octets().orElseThrow().length()).isEqualTo(200);
            assertThat(cpu.jobs).hasSize(3);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void afterASilenceNoOtherJobGoes(boolean ranges) {
        tamper(2, pdu -> null);
        try (S7Client client = client(8, 200).rangeReads(ranges).build()) {
            List<ReadResult> r = S7ClientTest.get(client.readAll(LARGE));
            assertThat(r).extracting(ReadResult::isSuccess).containsExactly(true, false, false);
            assertThat(r).extracting(ReadResult::attempted).containsExactly(true, true, false);
            is(r.get(1).failure().orElseThrow(), S7TimeoutException.class, Delivery.UNKNOWN, FailureClass.LINK);
            is(r.get(2).failure().orElseThrow(), S7TimeoutException.class, Delivery.NOT_SENT, FailureClass.LINK);
            assertThat(cpu.jobs).hasSize(2);
        }
    }

    @Test
    void onlyTheLostVariablesAreReadAgain() {
        tamper(2, this::disconnect);
        try (S7Client client = client(8, 1_000).retryReads(true).build()) {
            assertThat(S7ClientTest.get(client.readAll(LARGE))).allMatch(ReadResult::isSuccess);
            assertThat(cpu.jobs).hasSize(4);
            assertThat(client.statistics().count(DiagnosticEvent.Type.RETRY)).isEqualTo(1);
        }
    }

    @Test
    void octetsThatAreNoValueFailTheirVariableOnly() {
        byte[] block = cpu.memory.get(1);
        cpu.memory.get(-0x1D)[2] = 0x0A; // T1: a digit above 9.
        block[1] = 0x13; // Month 13.
        block[20] = 2;
        block[21] = 9; // A text longer than its length.
        block[30] = 0x07;
        block[31] = (byte) 0xE9;
        block[32] = 2;
        block[33] = 30; // 30 February.
        List<S7Address> list = java.util.stream.Stream.of("DB1.DBW100:INT", "T1", "DB1.DBB0:DATE_AND_TIME",
                "DB1.DBB20:STRING[2]", "DB1.DBB30:DTL", "DB1.DBW102:INT").map(S7Address::parse).toList();
        try (S7Client client = client(8, 1_000).build()) {
            List<ReadResult> r = S7ClientTest.get(client.readAll(list));
            assertThat(r.get(0).isSuccess()).isTrue();
            assertThat(r.get(5).isSuccess()).isTrue();
            for (ReadResult bad : r.subList(1, 5)) {
                is(bad.failure().orElseThrow(), MalformedMessageException.class, Delivery.ANSWERED, FailureClass.DATA);
                assertThat(bad.octets().orElseThrow().length()).as(bad.toString()).isEqualTo(bad.address().octets());
            }
            assertThat(cpu.connects).hasSize(1);
        }
    }

    @Test
    void aWriteInSeveralMessagesCanBeDoneInPart() {
        S7Address a = S7Address.parse("DB1.DBB0:BYTE[500]");
        S7Value v = S7Value.bytes(S7Data.of(new byte[500]));
        cpu.memory.put(1, new byte[300]);
        try (S7Client client = client(8, 200).allowSplitWrites(true).build()) {
            PartialWriteException refused = (PartialWriteException) is(client.write(a, v), PartialWriteException.class,
                    Delivery.ANSWERED, FailureClass.ADDRESS);
            assertThat(refused.confirmedOctets()).isEqualTo(212);
            assertThat(refused.totalOctets()).isEqualTo(500);
            assertThat(refused).hasCauseInstanceOf(S7ItemException.class);
            assertThat(refused.hints()).containsExactly(InstallerHint.OFFSET_PAST_END);
            assertThat(cpu.jobs).hasSize(2);
            cpu.memory.put(1, new byte[500]);
            tamper(2, pdu -> null);
            is(client.write(a, v), PartialWriteException.class, Delivery.UNKNOWN, FailureClass.LINK);
            assertThat(cpu.jobs).hasSize(4);
        }
    }

    @Test
    void aSilenceStopsTheOtherWrites() {
        tamper(2, pdu -> null);
        S7Value v = S7Value.bytes(S7Data.of(new byte[200]));
        List<WriteRequest> requests = LARGE.stream().map(a -> new WriteRequest(a, v)).toList();
        try (S7Client client = client(8, 200).build()) {
            List<WriteResult> r = S7ClientTest.get(client.writeAll(requests));
            assertThat(r.get(0).isSuccess()).isTrue();
            is(r.get(1).failure().orElseThrow(), S7TimeoutException.class, Delivery.UNKNOWN, FailureClass.LINK);
            is(r.get(2).failure().orElseThrow(), S7TimeoutException.class, Delivery.NOT_SENT, FailureClass.LINK);
            assertThat(cpu.jobs).hasSize(2);
            tamper(2, pdu -> error(pdu, 0x8500)); // An answer: the others go on.
            assertThat(S7ClientTest.get(client.writeAll(requests))).extracting(WriteResult::isSuccess)
                    .containsExactly(true, false, true);
        }
    }

    @Test
    void timersAndCountersAreNotWritten() {
        try (S7Client client = client(8, 200).build()) {
            for (String a : List.of("T1", "C1")) {
                S7Value v = a.equals("T1") ? S7Value.of(S7Type.TIMER, Duration.ofSeconds(1)) : S7Value.of(S7Type.COUNTER, 1);
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> client.write(a, v))
                        .isInstanceOf(com.monindo.protocol.s7comm.S7ValueException.class).hasMessageContaining("refuses");
            }
            assertThat(cpu.connects).isEmpty();
        }
    }
}

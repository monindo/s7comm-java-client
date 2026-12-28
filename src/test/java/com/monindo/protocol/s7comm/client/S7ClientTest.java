package com.monindo.protocol.s7comm.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.ConnectionType;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.ReturnCode;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Area;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.BlockType;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.TextLengthException;
import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.codec.Cotp;
import com.monindo.protocol.s7comm.codec.Cyclic;
import com.monindo.protocol.s7comm.codec.DataItem;
import com.monindo.protocol.s7comm.codec.Item;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Range;
import com.monindo.protocol.s7comm.codec.UserData;
import com.monindo.protocol.s7comm.codec.Setup;
import com.monindo.protocol.s7comm.codec.Variables;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.kb.Requirement;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class S7ClientTest {

    private FakeCpu cpu;
    private final List<DiagnosticEvent> events = new CopyOnWriteArrayList<>();

    @BeforeEach
    void start() throws IOException {
        cpu = new FakeCpu();
    }

    @AfterEach
    void stop() throws IOException {
        cpu.close();
    }

    static <T> T get(CompletionStage<T> stage) {
        return stage.toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join();
    }

    static Throwable failure(CompletionStage<?> stage) {
        Throwable t = catchThrowable(() -> get(stage));
        assertThat(t).isInstanceOf(CompletionException.class);
        return t.getCause();
    }

    private static ClientLimits limits(int parallel, int queued, int requestMillis, int pdu) {
        return new ClientLimits(parallel, queued, Duration.ofMillis(requestMillis), Duration.ofMillis(1_000), pdu, 10_000);
    }

    private S7Client.Builder quick() {
        return cpu.client().limits(limits(8, 256, 200, 960)).diagnostics(events::add);
    }

    private void await(DiagnosticEvent.Type type) throws InterruptedException {
        for (int i = 0; i < 500 && events.stream().noneMatch(e -> e.type() == type); i++) {
            Thread.sleep(10);
        }
        assertThat(events).extracting(DiagnosticEvent::type).contains(type);
    }

    @Test
    @Requirement({"REQ-COTP-001", "REQ-COTP-004", "REQ-COTP-009", "REQ-COTP-010", "REQ-SET-001", "REQ-SET-005",
            "SEC-NET-001"})
    void theConnectionIsNegotiatedAtTheFirstRequest() throws Exception {
        try (S7Client client = cpu.client().rackSlot(0, 2).connectionType(ConnectionType.OP).build()) {
            Thread.sleep(50);
            assertThat(cpu.connects).isEmpty();
            assertThat(get(client.connect())).isEqualTo(new ConnectionInfo(240, 2, 1024));
            get(client.connect());
        }
        assertThat(cpu.connects).hasSize(1);
        assertThat(cpu.connects.get(0)).isEqualTo(new Cotp.Connect(false, 0, 1, 10, S7Data.ofHex("0100"),
                S7Data.ofHex("0202")));
        // A bare confirm, with a wrong reference.
        cpu.confirm = c -> new Cotp.Connect(true, 0, 0, 0, S7Data.empty(), S7Data.empty());
        try (S7Client client = quick().tsaps(Tsap.parse("10.00"), Tsap.parse("10.01")).build()) {
            assertThat(get(client.connect()).tpduSize()).isEqualTo(1024);
            await(DiagnosticEvent.Type.SECURITY_UNEXPECTED);
        }
        assertThat(cpu.connects.get(1).called()).isEqualTo(S7Data.ofHex("1001"));
        assertThat(cpu.connects.get(1).calling()).isEqualTo(S7Data.ofHex("1000"));
    }

    @Test
    @Requirement({"REQ-READ-001", "REQ-WRITE-001", "REQ-ADDR-001", "REQ-RC-004"})
    void valuesOfEveryAreaGoAndComeBack() {
        try (S7Client client = cpu.client().build()) {
            get(client.write("DB1.DBD4:REAL", S7Value.real(12.5f)));
            get(client.write("DB1.DBX1.3", S7Value.bool(true)));
            cpu.memory.get(1)[20] = 10; // As the program declares it.
            get(client.write("DB1.DBB20:STRING[10]", S7Value.string("hello")));
            get(client.write("MW10:INT[3]", S7Value.of(S7Type.INT, 1, -2, 3)));
            assertThat(get(client.read("DB1.DBD4:REAL")).asDouble()).isEqualTo(12.5);
            assertThat(get(client.read("DB1.DBX1.3")).asBoolean()).isTrue();
            assertThat(get(client.read("DB1.DBB1")).asLong()).isEqualTo(8);
            assertThat(get(client.read("DB1.DBB20:STRING[10]")).asText()).isEqualTo("hello");
            assertThat(get(client.read("MW10:INT[3]")).elements()).containsExactly(1L, -2L, 3L);
            cpu.memory.get(-0x1D)[11] = 0x25;
            assertThat(get(client.read("T5")).asDuration()).isEqualTo(Duration.ofMillis(250));
            assertThat(get(client.readOctets(S7Area.DATA_BLOCK, 1, 4, 4)).hex()).isEqualTo("41480000");
            assertThat(failure(client.read("DB9.DBB0"))).isInstanceOfSatisfying(S7ItemException.class,
                    e -> assertThat(e.returnCode()).isEqualTo(ReturnCode.NOT_FOUND));
            assertThat(failure(client.readOctets(S7Area.DATA_BLOCK, 1, 4_999, 2))).hasMessageContaining("0x05");
            assertThat(failure(client.write("DB9.DBB0", S7Value.of(S7Type.BYTE, 1)))).isInstanceOf(S7ItemException.class);
            assertThat(failure(client.read("DB1.DBB4:STRING[4]"))).isInstanceOf(MalformedMessageException.class)
                    .hasMessageContaining("another length");
            assertThatIllegalArgumentException().isThrownBy(() -> client.write("DB1.DBW0:INT", S7Value.real(1)));
        }
    }

    @Test
    @Requirement({"REQ-READ-001", "REQ-READ-006", "REQ-READ-007", "REQ-SET-003", "REQ-SET-004", "REQ-COTP-005",
            "REQ-COTP-006"})
    void readsOfAnySizeAreSplitAndPacked() {
        new Random(1).nextBytes(cpu.memory.get(1));
        try (S7Client client = cpu.client().build()) {
            byte[] all = cpu.memory.get(1);
            assertThat(get(client.readOctets(S7Area.DATA_BLOCK, 1, 0, 5_000)).bytes()).isEqualTo(all);
            assertThat(get(client.readOctets(S7Area.DATA_BLOCK, 1, 1, 223)).length()).isEqualTo(223);
            assertThat(get(client.read("DB1.DBD0:UDINT[1000]")).count()).isEqualTo(1_000);
            java.util.Arrays.fill(cpu.memory.get(-0x1C), (byte) 0);
            cpu.memory.get(-0x1C)[511] = 7;
            assertThat(get(client.read("C0:COUNTER[256]")).elements().get(255)).isEqualTo(7L);
            List<S7Address> many = IntStream.range(0, 300).mapToObj(i -> S7Address.parse("DB1.DBB" + i)).toList();
            List<ReadResult> results = get(client.readAll(many));
            for (int i = 0; i < 300; i++) {
                assertThat(results.get(i).value().asLong()).isEqualTo(all[i] & 0xFF);
            }
            assertThat(get(client.readAll(List.of()))).isEmpty();
        }
        assertThat(cpu.jobs).allSatisfy(j -> {
            assertThat(j.length()).isLessThanOrEqualTo(240);
            assertThat(Variables.items(j)).hasSizeLessThanOrEqualTo(20);
        });
        // 5000 octets in pieces of 222.
        assertThat(cpu.jobs.stream().limit(23)).allMatch(j -> Variables.items(j).size() == 1);
    }

    @Test
    @Requirement({"REQ-READ-005", "REQ-RC-004"})
    void aRefusedAddressDoesNotStopTheOthers() {
        try (S7Client client = cpu.client().build()) {
            List<ReadResult> r = get(client.readAll(List.of(S7Address.parse("DB1.DBB0"), S7Address.parse("DB9.DBB0"),
                    S7Address.parse("DB1.DBB4990:BYTE[4000]"), S7Address.parse("DB1.DBW2"))));
            assertThat(r).extracting(ReadResult::isSuccess).containsExactly(true, false, false, true);
            assertThat(r.get(0).failure()).isEmpty();
            assertThat(r.get(1).failure()).isPresent();
            assertThat(catchThrowable(() -> r.get(1).value())).isInstanceOf(S7ItemException.class);
            assertThat(r.get(0)).hasToString("ReadResult[DB1.DBB0, success]");
            assertThat(r.get(1).toString()).contains("DB9.DBB0", "0x0A");
            assertThat(get(client.writeAll(List.of(WriteRequest.of("DB9.DBB0", S7Value.of(S7Type.BYTE, 1)),
                    WriteRequest.of("DB1.DBB0", S7Value.of(S7Type.BYTE, 9))))))
                    .extracting(WriteResult::isSuccess).containsExactly(false, true);
            assertThat(cpu.memory.get(1)[0]).isEqualTo((byte) 9);
            assertThat(get(client.writeAll(List.of()))).isEmpty();
        }
    }

    /** Writes a text over another length, and checks that no octet of the data block changed. */
    private void refused(S7Client client, String address, S7Value value, int addressLength, int cpuLength) {
        byte[] before = cpu.memory.get(1).clone();
        assertThat(failure(client.write(address, value))).as(address).isInstanceOfSatisfying(TextLengthException.class,
                e -> {
                    assertThat(e.addressLength()).isEqualTo(addressLength);
                    assertThat(e.cpuLength()).isEqualTo(cpuLength);
                    assertThat(e.delivery()).isEqualTo(Delivery.NOT_SENT);
                });
        assertThat(cpu.memory.get(1)).isEqualTo(before);
    }

    @Test
    void aTextOfAnotherLengthIsRefusedAndItsNeighbourStays() {
        byte[] db = cpu.memory.get(1);
        db[0] = 10;
        try (S7Client client = cpu.client().build()) {
            get(client.write("DB1.DBD12:REAL", S7Value.real(42)));
            refused(client, "DB1.DBB0:STRING", S7Value.string("xyz"), 254, 10);
            refused(client, "DB1.DBB0:STRING[20]", S7Value.string("xyz"), 20, 10);
            refused(client, "DB1.DBB0:STRING[4]", S7Value.string("xyz"), 4, 10);
            refused(client, "DB1.DBB100:STRING[4]", S7Value.string("xyz"), 4, 0);
            db[1] = 11;
            refused(client, "DB1.DBB0:STRING[10]", S7Value.string("xyz"), 10, 10);
            db[1] = 0;
            assertThat(cpu.jobs).filteredOn(j -> j.function() == Pdu.WRITE).hasSize(1);
            java.util.Arrays.fill(db, 2, 12, (byte) 0x7E);
            get(client.write("DB1.DBB0:STRING[10]", S7Value.string("xyz")));
            assertThat(S7Data.of(db).slice(0, 16).hex()).isEqualTo("0a0378797a7e7e7e7e7e7e7e42280000");
            assertThat(get(client.read("DB1.DBD12:REAL")).asDouble()).isEqualTo(42);
            // A block that does not exist.
            assertThat(failure(client.write("DB9.DBB0:STRING[4]", S7Value.string("a"))))
                    .isInstanceOfSatisfying(S7ItemException.class, e -> {
                        assertThat(e.returnCode()).isEqualTo(ReturnCode.NOT_FOUND);
                        assertThat(e.delivery()).isEqualTo(Delivery.NOT_SENT);
                    });
        }
    }

    @Test
    void eachTextOfAnArrayIsChecked() {
        byte[] db = cpu.memory.get(1);
        db[0] = 3;
        db[6] = 4;
        S7Value two = S7Value.of(S7Type.STRING, "ab", "c");
        try (S7Client client = cpu.client().build()) {
            refused(client, "DB1.DBB0:STRING[3][2]", two, 3, 4);
            db[6] = 3;
            db[5] = db[10] = db[12] = 0x55; // The fill octet, the rest of the text and the neighbour.
            get(client.write("DB1.DBB0:STRING[3][2]", two));
            assertThat(S7Data.of(db).slice(0, 13).hex()).isEqualTo("03026162005503016300550055");
            assertThat(get(client.read("DB1.DBB0:STRING[3][2]"))).isEqualTo(two);
            db[101] = 5;
            S7Value wide = S7Value.of(S7Type.WSTRING, "\u0394x");
            refused(client, "DB1.DBB100:WSTRING[6]", wide, 6, 5);
            db[114] = 0x55;
            get(client.write("DB1.DBB100:WSTRING[5]", wide));
            assertThat(S7Data.of(db).slice(100, 15).hex()).isEqualTo("000500020394007800000000000055");
        }
    }

    @Test
    void aTextOfAnotherLengthDoesNotStopTheOtherWrites() {
        byte[] db = cpu.memory.get(1);
        db[0] = 10;
        try (S7Client client = cpu.client().build()) {
            List<WriteResult> r = get(client.writeAll(List.of(WriteRequest.of("DB1.DBB0:STRING", S7Value.string("a")),
                    WriteRequest.of("DB1.DBW300:INT", S7Value.int16(7)),
                    WriteRequest.of("DB1.DBB0:STRING[10]", S7Value.string("b")))));
            assertThat(r).extracting(WriteResult::isSuccess).containsExactly(false, true, true);
            assertThat(r.get(0).failure().orElseThrow()).isInstanceOf(TextLengthException.class);
            assertThat(db[2]).isEqualTo((byte) 'b');
            assertThat(db[301]).isEqualTo((byte) 7);
        }
    }

    @Test
    void anArrayOfTextsNeedsOneMessage() {
        byte[] db = cpu.memory.get(1);
        for (int i = 0; i < 30; i++) {
            db[i * 4] = 2;
        }
        S7Value many = S7Value.of(S7Type.STRING, java.util.Collections.nCopies(30, "ab"));
        try (S7Client client = cpu.client().build()) {
            assertThat(failure(client.write("DB1.DBB0:STRING[2][30]", many))).isInstanceOf(OverloadException.class);
            assertThat(cpu.jobs).isEmpty();
        }
        try (S7Client client = cpu.client().allowSplitWrites(true).build()) {
            get(client.write("DB1.DBB0:STRING[2][30]", many));
            assertThat(get(client.read("DB1.DBB0:STRING[2][30]"))).isEqualTo(many);
        }
    }

    @Test
    @Requirement({"REQ-WRITE-006", "SEC-DANGER-002"})
    void aLongWriteIsSplitOnlyIfPermitted() {
        S7Address a = S7Address.octets(S7Area.DATA_BLOCK, 1, 0, 1_000);
        byte[] octets = new byte[1_000];
        new Random(2).nextBytes(octets);
        S7Value v = S7Value.bytes(S7Data.of(octets));
        try (S7Client client = cpu.client().build()) {
            assertThat(failure(client.write(a, v))).isInstanceOf(OverloadException.class)
                    .hasMessageContaining("allowSplitWrites");
            assertThat(cpu.jobs).isEmpty();
        }
        try (S7Client client = cpu.client().allowSplitWrites(true).build()) {
            get(client.write(a, v));
            assertThat(java.util.Arrays.copyOf(cpu.memory.get(1), 1_000)).isEqualTo(octets);
            assertThat(cpu.jobs).hasSize(5).allMatch(j -> j.length() <= 240);
            // The first part of the value fails: the rest is not sent.
            cpu.jobs.clear();
            assertThat(failure(client.write(S7Address.octets(S7Area.DATA_BLOCK, 7, 0, 1_000), v)))
                    .isInstanceOf(S7ItemException.class);
            assertThat(cpu.jobs).hasSize(1);
        }
    }

    @Test
    @Requirement({"REQ-COTP-008", "REQ-SET-005", "REQ-ERR-002"})
    void refusedConnections() throws Exception {
        cpu.confirm = c -> new Cotp.Disconnect(1, 0, 3);
        try (S7Client client = quick().build()) {
            assertThat(failure(client.connect())).isInstanceOfSatisfying(ConnectionRefusedException.class,
                    e -> assertThat(e.reason()).isEqualTo(3));
            cpu.confirm = c -> null;
            assertThat(failure(client.connect())).isInstanceOfSatisfying(ConnectionRefusedException.class,
                    e -> assertThat(e.reason()).isEqualTo(-1));
            cpu.confirm = c -> c;
            cpu.grant = s -> new Setup(1, 1, 961);
            assertThat(failure(client.connect())).isInstanceOf(MalformedMessageException.class)
                    .hasMessageContaining("ClientLimits pduLength");
            cpu.grant = s -> new Setup(1, 1, 127);
            assertThat(failure(client.connect())).isInstanceOf(MalformedMessageException.class);
            cpu.grant = s -> new Setup(0, 9, 128);
            assertThat(get(client.connect())).isEqualTo(new ConnectionInfo(128, 1, 1024));
            assertThat(get(client.readOctets(S7Area.DATA_BLOCK, 1, 0, 500)).length()).isEqualTo(500);
        }
        int free;
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            free = s.getLocalPort();
        }
        try (S7Client client = quick().port(free).build()) {
            assertThat(failure(client.connect())).isInstanceOf(ConnectionClosedException.class);
        }
        try (S7Client client = S7Client.builder("host.invalid").build()) {
            assertThat(failure(client.connect())).isInstanceOf(ConnectionClosedException.class);
        }
    }

    @Test
    @Requirement({"REQ-ROB-004", "SEC-RES-002"})
    void aCpuThatStaysSilentDuringTheSetUp() throws Exception {
        try (ServerSocket silent = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                S7Client client = quick().port(silent.getLocalPort()).build()) {
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(S7TimeoutException.class)
                    .hasMessageContaining("connectTimeout");
        }
    }

    @Test
    @Requirement({"REQ-ROB-004", "REQ-ROB-005", "REQ-PDU-003", "REQ-SET-004", "SEC-REPLY-001", "SEC-RES-002"})
    void aLateAnswerIsNotTakenForAnother() throws Exception {
        List<Pdu> held = new CopyOnWriteArrayList<>();
        try (S7Client client = quick().build()) {
            get(client.connect());
            cpu.tamper = pdu -> {
                if (held.isEmpty()) {
                    held.add(pdu);
                    return null;
                }
                return pdu;
            };
            CompletionStage<S7Value> lost = client.read("DB1.DBB0");
            Thread.sleep(50);
            for (int i = 0; i < 3; i++) { // The CPU answers the others: the connection stays open.
                get(client.read("DB1.DBB1"));
            }
            assertThat(failure(lost)).isInstanceOf(S7TimeoutException.class).hasMessageContaining("requestTimeout");
            cpu.memory.get(1)[2] = 5;
            assertThat(get(client.read("DB1.DBB2")).asLong()).isEqualTo(5);
            cpu.push(held.get(0));
            await(DiagnosticEvent.Type.SECURITY_UNMATCHED);
            assertThat(get(client.read("DB1.DBB2")).asLong()).isEqualTo(5);
            cpu.push(held.get(0)); // A second time: no job at all.
            assertThat(get(client.read("DB1.DBB2")).asLong()).isEqualTo(5);
            assertThat(cpu.connects).hasSize(1);
            // Silence: a new connection.
            cpu.tamper = pdu -> null;
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(S7TimeoutException.class);
            cpu.tamper = pdu -> pdu;
            get(client.read("DB1.DBB0"));
            assertThat(cpu.connects).hasSize(2);
            assertThat(client.statistics().count(DiagnosticEvent.Type.TIMEOUT)).isEqualTo(2);
        }
    }

    @Test
    @Requirement({"REQ-PDU-003", "REQ-READ-006", "REQ-PDU-004", "SEC-REPLY-001", "SEC-PKT-001",
            "SEC-INPUT-001"})
    void answersThatDoNotFitFailTheRequestAndCloseTheConnection() {
        cpu.grant = s -> new Setup(1, 1, 240);
        try (S7Client client = quick().build()) {
            List<java.util.function.UnaryOperator<Pdu>> bad = List.of(
                    p -> new Pdu(p.type(), p.reference(), 0, S7Data.ofHex("0501"), p.data()),
                    p -> new Pdu(Pdu.USER_DATA, p.reference(), 0, S7Data.ofHex("000112081284010100000000"), S7Data.empty()),
                    p -> new Pdu(p.type(), p.reference(), 0, p.parameters(), S7Data.of(new byte[300])));
            for (var t : bad) {
                cpu.tamper = t;
                assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(MalformedMessageException.class);
            }
            assertThat(cpu.connects).hasSize(3);
            for (var t : List.<java.util.function.UnaryOperator<Pdu>>of(
                    p -> new Pdu(p.type(), p.reference(), 0, S7Data.ofHex("0402"), p.data()),
                    p -> new Pdu(p.type(), p.reference(), 0, p.parameters(), S7Data.ofHex("ff0400100102")))) {
                cpu.tamper = t;
                assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(MalformedMessageException.class);
            }
            cpu.tamper = p -> new Pdu(Pdu.ACK, p.reference(), 0x8104, S7Data.empty(), S7Data.empty());
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(S7ErrorException.class).hasMessageContaining("PUT/GET");
            assertThat(failure(client.write("DB1.DBB0", S7Value.of(S7Type.BYTE, 1)))).isInstanceOf(S7ErrorException.class);
            cpu.tamper = p -> p;
            for (byte[] wire : List.of(new byte[] {4, 0, 0, 7, 2, (byte) 0xF0, 0}, S7Data.ofHex("0300000702f08033").bytes(),
                    S7Data.ofHex("0300000b06d00001000100").bytes(), S7Data.ofHex("0300000b06800001000100").bytes())) {
                get(client.read("DB1.DBB0"));
                cpu.wire = o -> wire;
                assertThat(failure(client.read("DB1.DBB0"))).isInstanceOfAny(MalformedMessageException.class,
                        ConnectionClosedException.class);
                cpu.wire = o -> o;
            }
        }
    }

    @Test
    @Requirement({"REQ-ROB-006", "REQ-CTL-003", "SEC-DANGER-002"})
    void onlyAReadIsSentAgain() {
        cpu.closeOnJob = true;
        try (S7Client client = quick().retryReads(true).build()) {
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(ConnectionClosedException.class);
            assertThat(cpu.jobs).hasSize(2);
            cpu.jobs.clear();
            assertThat(failure(client.write("DB1.DBB0", S7Value.of(S7Type.BYTE, 1))))
                    .isInstanceOf(ConnectionClosedException.class);
            assertThat(failure(client.stop())).isInstanceOf(ConnectionClosedException.class);
            assertThat(cpu.jobs).hasSize(2);
            cpu.closeOnJob = false;
            get(client.read("DB1.DBB0"));
            assertThat(client.statistics().count(DiagnosticEvent.Type.RETRY)).isEqualTo(1);
        }
        cpu.closeOnJob = true;
        cpu.jobs.clear();
        try (S7Client client = quick().build()) {
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(ConnectionClosedException.class);
            assertThat(cpu.jobs).hasSize(1);
        }
    }

    @Test
    @Requirement({"SEC-RES-001", "SEC-RES-002"})
    void theQueueHasABoundAndQueuedJobsTimeOut() {
        cpu.tamper = pdu -> null;
        try (S7Client client = cpu.client().limits(limits(1, 2, 300, 240)).build()) {
            get(client.connect());
            List<CompletionStage<S7Value>> all = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                all.add(client.read("DB1.DBB" + i));
            }
            assertThat(failure(all.get(3))).isInstanceOf(OverloadException.class).hasMessageContaining("queuedJobs");
            assertThat(failure(all.get(0))).isInstanceOf(S7TimeoutException.class);
            assertThat(failure(all.get(1))).isInstanceOfAny(ConnectionClosedException.class, S7TimeoutException.class);
        }
    }

    @Test
    @Requirement({"REQ-UD-006", "SEC-REPLY-001"})
    void messagesThatNobodyAskedForAreDropped() throws Exception {
        try (S7Client client = quick().build()) {
            get(client.connect());
            cpu.push(new Pdu(Pdu.USER_DATA, 0, 0, S7Data.ofHex("0100101000000300"), S7Data.empty()));
            cpu.push(new Pdu(Pdu.USER_DATA, 0, 0, S7Data.ofHex("000112081204110100000000"), S7Data.ofHex("0a000000")));
            // Neither its parameters nor its data are those of user data: nobody waits for it, so it is dropped too.
            cpu.push(new Pdu(Pdu.USER_DATA, 0, 0, S7Data.ofHex("000113081204110100000000"), S7Data.empty()));
            cpu.push(new Pdu(Pdu.USER_DATA, 0, 0, S7Data.ofHex("000112081204030100000000"), S7Data.ofHex("ff0900050102")));
            cpu.push(new Pdu(Pdu.ACK_DATA, 99, 0, S7Data.ofHex("0401"), S7Data.empty()));
            await(DiagnosticEvent.Type.SECURITY_UNMATCHED);
            assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_UNEXPECTED)).isEqualTo(2);
            assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_MALFORMED)).isEqualTo(2);
            get(client.read("DB1.DBB0"));
            assertThat(cpu.connects).hasSize(1);
        }
    }

    @Test
    void aWatchGivesTheChanges() throws Exception {
        LinkedBlockingQueue<ReadResult> changes = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Throwable> failures = new LinkedBlockingQueue<>();
        List<S7Address> list = List.of(S7Address.parse("DB1.DBB0"), S7Address.parse("DB9.DBB0"));
        try (S7Client client = quick().build()) {
            Watch watch = client.watch(list, Duration.ofMillis(10), new WatchListener() {
                @Override
                public void changed(ReadResult result) {
                    changes.add(result);
                    throw new IllegalStateException("isolated");
                }

                @Override
                public void failed(com.monindo.protocol.s7comm.S7Exception failure) {
                    failures.add(failure);
                }
            });
            assertThat(changes.poll(5, TimeUnit.SECONDS).value().asLong()).isZero();
            assertThat(changes.poll(5, TimeUnit.SECONDS).isSuccess()).isFalse();
            assertThat(changes.poll(100, TimeUnit.MILLISECONDS)).isNull();
            cpu.memory.get(1)[0] = 3;
            assertThat(changes.poll(5, TimeUnit.SECONDS).value().asLong()).isEqualTo(3);
            cpu.closeConnections();
            cpu.closeOnJob = true;
            assertThat(failures.poll(5, TimeUnit.SECONDS)).isInstanceOf(ConnectionClosedException.class);
            cpu.closeOnJob = false;
            assertThat(changes.poll(5, TimeUnit.SECONDS).value().asLong()).isEqualTo(3); // Everything again.
            watch.close();
            Thread.sleep(50);
            int jobs = cpu.jobs.size();
            Thread.sleep(60);
            assertThat(cpu.jobs).hasSize(jobs);
            assertThatIllegalArgumentException().isThrownBy(() -> client.watch(List.of(), Duration.ofSeconds(1), r -> { }));
            assertThatIllegalArgumentException().isThrownBy(() -> client.watch(list, Duration.ZERO, r -> { }));
            client.watch(list, Duration.ofMillis(1), r -> { });
        }
    }

    @Test
    @Requirement({"SEC-LIFE-001", "REQ-ROB-004"})
    void closeEndsEverything() throws Exception {
        cpu.tamper = pdu -> null;
        for (int i = 0; i < 20; i++) {
            S7Client client = cpu.client().build();
            get(client.connect());
            CompletionStage<S7Value> waiting = client.read("DB1.DBB0");
            client.close();
            client.close();
            assertThat(failure(waiting)).isInstanceOf(ConnectionClosedException.class);
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(ConnectionClosedException.class);
        }
        Thread.sleep(50);
        assertThat(Thread.getAllStackTraces().keySet()).noneMatch(t -> t.getName().startsWith("s7comm-client"));
        java.util.concurrent.ExecutorService mine = java.util.concurrent.Executors.newSingleThreadExecutor();
        cpu.client().callbackExecutor(mine).build().close();
        assertThat(mine.isShutdown()).isFalse();
        mine.shutdown();
    }

    @Test
    void theBuilderChecksItsValues() {
        assertThatIllegalArgumentException().isThrownBy(() -> S7Client.builder(" "));
        for (Runnable r : List.<Runnable>of(() -> cpu.client().port(0), () -> cpu.client().rackSlot(8, 0),
                () -> limits(0, 1, 1, 240), () -> limits(33, 1, 1, 240), () -> limits(1, 0, 1, 240),
                () -> limits(1, 1, 0, 240), () -> limits(1, 1, 1, 127), () -> limits(1, 1, 1, 8_193),
                () -> new ClientLimits(1, 1, Duration.ofSeconds(1), Duration.ZERO, 240, 1),
                () -> new ClientLimits(1, 1, Duration.ofSeconds(1), Duration.ofSeconds(1), 240, 0))) {
            assertThatIllegalArgumentException().isThrownBy(r::run);
        }
        assertThat(ClientLimits.defaults().pduLength()).isEqualTo(960);
    }

    /** Answers the requests of the subscriptions, with the identifier 4. */
    private List<Pdu> subscriptions(Pdu job) {
        UserData u = UserData.decode(job);
        if (u.group() != Cyclic.GROUP) {
            return List.of();
        }
        if (u.subfunction() == Cyclic.END) {
            return List.of(u.answer(Cyclic.ended(u.data()), S7Data.empty(), false).pdu(job.reference()));
        }
        Item item = Cyclic.decode(u.data()).items().get(0);
        return List.of(u.answer(4, Cyclic.values(List.of(DataItem.success(item, Range.encode(
                item.ranges().stream().map(cpu::range).toList())))), false).pdu(job.reference()));
    }

    private void push(int id, int subfunction, String values) throws IOException {
        cpu.push(UserData.indication(id, subfunction, S7Data.ofHex(values)).pdu(0));
    }

    @Test
    @Requirement({"REQ-CYC-001", "REQ-CYC-002", "REQ-CYC-003", "REQ-CYC-005", "REQ-CYC-006"})
    void aSubscriptionGivesTheChanges() throws Exception {
        LinkedBlockingQueue<ReadResult> changes = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Throwable> failures = new LinkedBlockingQueue<>();
        cpu.services = this::subscriptions;
        List<S7Address> list = List.of(S7Address.parse("DB1.DBW0"), S7Address.parse("DB1.DBX4.1"),
                S7Address.parse("DB9.DBB0"));
        try (S7Client client = quick().build()) {
            Subscription s = get(client.subscribe(list, Duration.ofMillis(150), new WatchListener() {
                @Override
                public void changed(ReadResult result) {
                    changes.add(result);
                    throw new IllegalStateException("isolated");
                }

                @Override
                public void failed(com.monindo.protocol.s7comm.S7Exception failure) {
                    failures.add(failure);
                }
            }));
            assertThat(UserData.decode(cpu.jobs.get(0)).data().hex())
                    .isEqualTo("000100021211b003020001000001000100040100090000");
            assertThat(changes.poll(5, TimeUnit.SECONDS).value().asLong()).isZero();
            assertThat(changes.poll(5, TimeUnit.SECONDS).value().asBoolean()).isFalse();
            assertThat(changes.poll(5, TimeUnit.SECONDS).isSuccess()).isFalse();
            push(4, 5, "0001ff090004feff02fe"); // Bit 1 of octet 4.
            ReadResult bit = changes.poll(5, TimeUnit.SECONDS);
            assertThat(bit.address()).isEqualTo(list.get(1));
            assertThat(bit.value().asBoolean()).isTrue();
            // Dropped: another subscription, another subfunction, one that does not fit; and no change of the bit.
            push(5, 5, "0001ff090004feff00fe");
            push(4, 7, "0001ff090004feff00fe");
            push(4, 5, "0001ff090003fefe");
            push(4, 5, "0001ff090004feff03fe");
            push(4, 5, "0001ff090005ff0007fefe");
            assertThat(changes.poll(5, TimeUnit.SECONDS).value().asLong()).isEqualTo(7);
            assertThat(client.statistics().count(DiagnosticEvent.Type.SECURITY_UNEXPECTED)).isEqualTo(3);
            assertThat(cpu.connects).hasSize(1);
            // After a lost connection, every value again.
            cpu.closeConnections();
            assertThat(failures.poll(5, TimeUnit.SECONDS)).isInstanceOf(ConnectionClosedException.class);
            for (int i = 0; i < 3; i++) {
                assertThat(changes.poll(5, TimeUnit.SECONDS)).isNotNull();
            }
            assertThat(cpu.connects).hasSize(2);
            s.close();
            s.close();
            for (int i = 0; i < 500 && cpu.jobs.size() < 3; i++) {
                Thread.sleep(10);
            }
            assertThat(UserData.decode(cpu.jobs.get(2)).data().hex()).isEqualTo("0504");
        }
    }

    @Test
    @Requirement({"REQ-CYC-001", "REQ-CYC-003"})
    void subscriptionsThatCannotStart() throws Exception {
        try (S7Client client = quick().build()) {
            Duration second = Duration.ofSeconds(1);
            for (List<String> l : List.of(List.<String>of(), List.of("MB0"), List.of("DB1.DBB65536"),
                    java.util.Collections.nCopies(51, "DB1.DBB0"))) {
                assertThatIllegalArgumentException().isThrownBy(
                        () -> client.subscribe(l.stream().map(S7Address::parse).toList(), second, r -> { }));
            }
            List<S7Address> one = List.of(S7Address.parse("DB1.DBB0"));
            assertThatIllegalArgumentException().isThrownBy(() -> client.subscribe(one, Duration.ZERO, r -> { }));
            assertThat(failure(client.subscribe(List.of(S7Address.parse("DB1.DBB0:BYTE[400]")), second, r -> { })))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("several subscriptions");
            assertThat(failure(client.subscribe(one, second, r -> { })))
                    .isInstanceOf(com.monindo.protocol.s7comm.S7ErrorException.class);
            cpu.services = job -> List.of(UserData.decode(job).refuse(0x8104).pdu(job.reference()));
            assertThat(failure(client.subscribe(one, second, r -> { })))
                    .isInstanceOf(com.monindo.protocol.s7comm.S7ErrorException.class);
            // The CPU starts it, but its first values do not fit: the client asks the CPU to end it.
            cpu.jobs.clear();
            cpu.services = job -> {
                UserData u = UserData.decode(job);
                S7Data data = u.subfunction() == Cyclic.CHANGES ? S7Data.ofHex("0002") : S7Data.empty();
                return List.of(u.answer(9, data, false).pdu(job.reference()));
            };
            assertThat(failure(client.subscribe(one, second, r -> { }))).isInstanceOf(MalformedMessageException.class);
            for (int i = 0; i < 500 && cpu.jobs.size() < 2; i++) {
                Thread.sleep(10);
            }
            UserData end = UserData.decode(cpu.jobs.get(1));
            assertThat(end.subfunction()).isEqualTo(Cyclic.END);
            assertThat(end.data().hex()).isEqualTo("0509");
            assertThat(cpu.connects).hasSize(1);
        }
    }

    @Test
    @Requirement({"REQ-ITEM-004", "REQ-READ-006"})
    void theShortFormReadsManyVariablesAtOnce() {
        new java.util.Random(3).nextBytes(cpu.memory.get(1));
        List<S7Address> list = new java.util.ArrayList<>();
        for (int i = 0; i < 120; i++) {
            list.add(S7Address.parse("DB1.DBW" + i * 6));
            list.add(S7Address.parse("DB1.DBX" + i + "." + i % 8));
        }
        list.add(S7Address.parse("MB3"));
        list.add(S7Address.parse("DB9.DBB0"));
        list.add(S7Address.parse("DB1.DBB0:BYTE[1000]"));
        list.add(S7Address.parse("DB1.DBB7:BYTE[200]"));
        try (S7Client usual = quick().build(); S7Client ranges = quick().rangeReads(true).build()) {
            List<ReadResult> expected = get(usual.readAll(list));
            int jobs = cpu.jobs.size();
            List<ReadResult> actual = get(ranges.readAll(list));
            assertThat(cpu.jobs.size() - jobs).isLessThan(jobs);
            for (int i = 0; i < list.size(); i++) {
                assertThat(actual.get(i).address()).isEqualTo(list.get(i));
                assertThat(actual.get(i).isSuccess()).as(list.get(i).toString()).isEqualTo(expected.get(i).isSuccess());
                if (expected.get(i).isSuccess()) {
                    assertThat(actual.get(i).value()).as(list.get(i).toString()).isEqualTo(expected.get(i).value());
                }
            }
            cpu.tamper = pdu -> pdu.answer(0, pdu.parameters(), S7Data.ofHex("05000000"));
            assertThat(failure(ranges.read("DB1.DBW0"))).isInstanceOf(S7ItemException.class);
            cpu.tamper = pdu -> pdu.answer(0, pdu.parameters(), S7Data.ofHex("ff090002ff00"));
            assertThat(failure(ranges.read("DB1.DBW0"))).isInstanceOf(MalformedMessageException.class);
        }
    }

    @Test
    void anomalyReportsNameTheReportInTheEvent() throws Exception {
        try (S7Client client = quick().anomalyReports(true).build()) {
            cpu.tamper = pdu -> pdu.answer(0, pdu.parameters(), S7Data.ofHex("ff040008aa"));
            assertThat(failure(client.read("DB1.DBW0"))).isInstanceOf(MalformedMessageException.class);
            await(DiagnosticEvent.Type.SECURITY_MALFORMED);
            assertThat(events).filteredOn(e -> e.type() == DiagnosticEvent.Type.SECURITY_MALFORMED).singleElement()
                    .satisfies(e -> assertThat(e.detail()).contains("(report "));
        }
    }

    /** The end of an upload is another message: the report holds the part that does not decode. */
    @Test
    void anomalyReportOfAnUploadHoldsTheWrongPart() throws Exception {
        List<String> reports = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord r) {
                reports.add(new java.util.logging.SimpleFormatter().formatMessage(r));
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        java.util.logging.Logger logger = java.util.logging.Logger.getLogger("com.monindo.protocol.s7comm.anomaly");
        logger.addHandler(handler);
        cpu.services = q -> List.of(switch (q.function()) {
            case Pdu.START_UPLOAD -> q.answer(0, S7Data.ofHex("1d000100000000070730303031303030"), S7Data.empty());
            case Pdu.UPLOAD -> q.answer(0, S7Data.ofHex("1e00"), S7Data.ofHex("00ca00fb0102")); // 202 octets announced, 2 sent.
            default -> q.answer(0, S7Data.ofHex("1f"), S7Data.empty());
        });
        try (S7Client client = quick().anomalyReports(true).build()) {
            assertThat(failure(client.uploadBlock(BlockType.DB, 1))).isInstanceOf(MalformedMessageException.class);
            await(DiagnosticEvent.Type.SECURITY_MALFORMED);
            for (int i = 0; i < 200 && reports.isEmpty(); i++) {
                Thread.sleep(10);
            }
        } finally {
            logger.removeHandler(handler);
        }
        assertThat(events).filteredOn(e -> e.type() == DiagnosticEvent.Type.SECURITY_MALFORMED).hasSize(1);
        assertThat(cpu.jobs.get(cpu.jobs.size() - 1).function()).isEqualTo(Pdu.END_UPLOAD);
        assertThat(reports).singleElement().satisfies(r -> assertThat(r).contains("function-1e").doesNotContain("function-1f"));
    }
}

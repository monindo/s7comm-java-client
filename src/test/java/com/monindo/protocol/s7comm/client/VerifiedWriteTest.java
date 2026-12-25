package com.monindo.protocol.s7comm.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.FailureClass;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.S7ValueException;
import com.monindo.protocol.s7comm.TextLengthException;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Variables;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class VerifiedWriteTest {

    private FakeCpu cpu;

    @BeforeEach
    void start() throws IOException {
        cpu = new FakeCpu();
    }

    @AfterEach
    void stop() throws IOException {
        cpu.close();
    }

    private S7Client.Builder client() {
        return cpu.client().limits(new ClientLimits(8, 256, Duration.ofMillis(300), Duration.ofSeconds(1), 960, 10_000));
    }

    /** The program of the CPU changes an octet at once after a write. */
    private void program(int octet, int value) {
        cpu.tamper = pdu -> {
            if (pdu.function() == Pdu.WRITE) {
                cpu.memory.get(1)[octet] = (byte) value;
            }
            return pdu;
        };
    }

    private List<Integer> functions() {
        return cpu.jobs.stream().map(Pdu::function).toList();
    }

    @Test
    void theValueThatWasReadComesBack() {
        S7Value text = S7Value.string("ab");
        cpu.memory.get(1)[20] = 4; // STRING[4]
        try (S7Client client = client().build()) {
            assertThat(S7ClientTest.get(client.writeVerified("DB1.DBD4:REAL", S7Value.real(1.5f))).asDouble()).isEqualTo(1.5);
            assertThat(functions()).containsExactly(Pdu.WRITE, Pdu.READ);
            program(25, 'z'); // An octet after the characters does not count.
            cpu.jobs.clear();
            assertThat(S7ClientTest.get(client.writeVerified("DB1.DBB20:STRING[4]", text))).isEqualTo(text);
            assertThat(functions()).containsExactly(Pdu.READ, Pdu.WRITE, Pdu.READ);
            program(0, 0x81); // Another bit of the octet does not count either.
            assertThat(S7ClientTest.get(client.writeVerified("DB1.DBX0.0", S7Value.bool(true))).asBoolean()).isTrue();
        }
    }

    @Test
    void anotherValueIsATypedFailure() {
        program(1, 9);
        S7Value five = S7Value.int16(5);
        try (S7Client client = client().build()) {
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBW0:INT", five)))
                    .isInstanceOfSatisfying(WriteNotVerifiedException.class, e -> {
                        assertThat(e.written()).isEqualTo(five);
                        assertThat(e.readBack()).contains(S7Value.int16(9));
                        assertThat(e.writtenOctets().hex()).isEqualTo("0005");
                        assertThat(e.readBackOctets().orElseThrow().hex()).isEqualTo("0009");
                        assertThat(e.delivery()).isEqualTo(Delivery.ANSWERED);
                        assertThat(e.failureClass()).isEqualTo(FailureClass.DATA);
                        assertThat(e).hasNoCause().hasMessageContaining("another value");
                    });
            program(0, 0); // A command bit that the program resets.
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBX0.3", S7Value.bool(true))))
                    .isInstanceOf(WriteNotVerifiedException.class);
            program(41, 0x13); // Octets that are no value.
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBB40:DATE_AND_TIME",
                    S7Value.of(S7Type.DATE_AND_TIME, java.time.LocalDateTime.of(2026, 12, 24, 10, 0)))))
                    .isInstanceOfSatisfying(WriteNotVerifiedException.class, e -> {
                        assertThat(e.readBack()).isEmpty();
                        assertThat(e.readBackOctets()).isPresent();
                        assertThat(e).hasCauseInstanceOf(MalformedMessageException.class);
                    });
        }
    }

    @Test
    void aFailedReadSaysThatTheWriteWasConfirmed() {
        cpu.tamper = pdu -> pdu.function() == Pdu.READ ? null : pdu;
        try (S7Client client = client().retryReads(true).build()) {
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBW0:INT", S7Value.int16(5))))
                    .isInstanceOfSatisfying(WriteNotVerifiedException.class, e -> {
                        assertThat(e.readBack()).isEmpty();
                        assertThat(e.readBackOctets()).isEmpty();
                        assertThat(e.delivery()).isEqualTo(Delivery.ANSWERED);
                        assertThat(e.failureClass()).isEqualTo(FailureClass.LINK);
                        assertThat(e).hasCauseInstanceOf(S7TimeoutException.class).hasMessageContaining("confirmed");
                    });
            assertThat(functions()).containsExactly(Pdu.WRITE, Pdu.READ);
            cpu.tamper = pdu -> pdu; // The next request opens a new connection.
            S7ClientTest.get(client.writeVerified("DB1.DBW0:INT", S7Value.int16(5)));
        }
    }

    @Test
    void aFailedWriteIsNotRead() {
        try (S7Client client = client().allowSplitWrites(true).build()) {
            assertThat(S7ClientTest.failure(client.writeVerified("DB9.DBW0:INT", S7Value.int16(5))))
                    .isInstanceOf(S7ItemException.class);
            assertThat(functions()).containsExactly(Pdu.WRITE);
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBB20:STRING[4]", S7Value.string("a"))))
                    .isInstanceOf(TextLengthException.class);
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBB0:BYTE[500]",
                    S7Value.bytes(S7Data.of(new byte[500]))))).isInstanceOf(OverloadException.class);
            assertThat(functions()).containsExactly(Pdu.WRITE, Pdu.READ);
            cpu.tamper = pdu -> null;
            assertThat(S7ClientTest.failure(client.writeVerified("DB1.DBW0:INT", S7Value.int16(5))))
                    .isInstanceOfSatisfying(S7TimeoutException.class,
                            e -> assertThat(e.delivery()).isEqualTo(Delivery.UNKNOWN));
        }
    }

    @Test
    void noOtherRequestGoesBetween() {
        try (S7Client client = client().build()) {
            S7ClientTest.get(client.connect());
            List<CompletionStage<?>> all = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                all.add(client.read("DB1.DBB" + (100 + i)));
                all.add(client.writeVerified("DB1.DBW" + 2 * i + ":INT", S7Value.int16(i)));
                all.add(client.write("DB1.DBB" + (200 + i), S7Value.of(S7Type.BYTE, 1)));
            }
            all.forEach(S7ClientTest::get);
        }
        List<Pdu> jobs = List.copyOf(cpu.jobs);
        assertThat(jobs).hasSize(80);
        int verified = 0;
        for (int i = 0; i < jobs.size(); i++) {
            int address = Variables.items(jobs.get(i)).get(0).address() / 8;
            if (jobs.get(i).function() == Pdu.WRITE && address < 100) {
                assertThat(jobs.get(i + 1).function()).isEqualTo(Pdu.READ);
                assertThat(Variables.items(jobs.get(i + 1)).get(0).address() / 8).isEqualTo(address);
                verified++;
            }
        }
        assertThat(verified).isEqualTo(20);
    }

    @Test
    void aVerifiedWriteCanExpireBeforeItsTurn() {
        cpu.tamper = pdu -> null;
        try (S7Client client = client().build()) {
            S7ClientTest.get(client.connect());
            CompletionStage<S7Value> slow = client.read("DB1.DBB0");
            CompletionStage<S7Value> waiting = client.writeVerified("DB1.DBW0:INT", S7Value.int16(5));
            assertThat(S7ClientTest.failure(slow)).isInstanceOf(S7TimeoutException.class);
            assertThat(((com.monindo.protocol.s7comm.S7Exception) S7ClientTest.failure(waiting)).delivery())
                    .isEqualTo(Delivery.NOT_SENT);
            assertThat(functions()).containsExactly(Pdu.READ);
        }
    }

    @Test
    void nanNeedsASetting() {
        S7Address a = S7Address.parse("DB1.DBD0:REAL");
        S7Value nan = S7Value.real(Float.NaN);
        try (S7Client client = client().build()) {
            for (org.assertj.core.api.ThrowableAssert.ThrowingCallable c : List.<org.assertj.core.api.ThrowableAssert.ThrowingCallable>of(
                    () -> client.write(a, nan), () -> client.writeVerified(a, S7Value.real(Float.POSITIVE_INFINITY)),
                    () -> client.writeAll(List.of(new WriteRequest(a, nan))))) {
                assertThatThrownBy(c).isInstanceOfSatisfying(S7ValueException.class,
                        e -> assertThat(e.reason()).isEqualTo(S7ValueException.Reason.NOT_FINITE))
                        .hasMessageContaining("allowNonFiniteWrites");
            }
            assertThat(cpu.connects).isEmpty();
        }
        program(3, 1); // The CPU keeps another NaN.
        try (S7Client client = client().allowNonFiniteWrites(true).build()) {
            assertThat(S7ClientTest.get(client.writeVerified(a, nan)).isFinite()).isFalse();
            assertThat(S7ClientTest.get(client.readAll(List.of(a))).get(0).octets().orElseThrow().hex()).isEqualTo("7fc00001");
        }
    }

    @Test
    void theCharacterSetIsASetting() {
        cpu.memory.get(1)[0] = 4;
        S7Value euro = S7Value.string("5\u20AC");
        S7Address a = S7Address.parse("DB1.DBB0:STRING[4]");
        try (S7Client client = client().textCharset(Charset.forName("windows-1252")).build()) {
            assertThat(S7ClientTest.get(client.writeVerified(a, euro))).isEqualTo(euro);
            assertThat(cpu.memory.get(1)[3]).isEqualTo((byte) 0x80);
            cpu.memory.get(1)[3] = (byte) 0x81;
            assertThat(S7ClientTest.get(client.readAll(List.of(a, S7Address.parse("DB1.DBW8"))))).extracting(
                    ReadResult::isSuccess).containsExactly(false, true);
        }
        try (S7Client client = client().build()) {
            assertThatThrownBy(() -> client.write(a, euro)).isInstanceOf(S7ValueException.class)
                    .hasMessageContaining("textCharset");
        }
        assertThatIllegalArgumentException().isThrownBy(() -> client().textCharset(StandardCharsets.UTF_8));
        assertThatIllegalArgumentException().isThrownBy(() -> client().textCharset(StandardCharsets.UTF_16BE));
    }

    @Test
    void theOctetOfABit() {
        cpu.memory.get(1)[0] = 0x7F;
        try (S7Client client = client().build()) {
            List<ReadResult> r = S7ClientTest.get(client.readAll(List.of(S7Address.parse("DB1.DBX0.3"),
                    S7Address.parse("DB1.DBX0.7"))));
            assertThat(r).extracting(x -> x.octets().orElseThrow().hex()).containsExactly("01", "00");
        }
    }
}

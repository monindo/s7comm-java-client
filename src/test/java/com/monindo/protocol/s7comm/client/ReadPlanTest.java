package com.monindo.protocol.s7comm.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.codec.Item;
import com.monindo.protocol.s7comm.codec.Setup;
import com.monindo.protocol.s7comm.codec.Variables;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(30)
class ReadPlanTest {

    private FakeCpu cpu;

    @BeforeEach
    void start() throws IOException {
        cpu = new FakeCpu();
        grant(480);
        new Random(4).nextBytes(cpu.memory.get(1));
    }

    @AfterEach
    void stop() throws IOException {
        cpu.close();
    }

    private void grant(int pduLength) {
        cpu.grant = s -> new Setup(2, 2, pduLength);
    }

    private static List<S7Address> addresses(String... all) {
        return Stream.of(all).map(S7Address::parse).toList();
    }

    private static List<S7Address> reals(int count) {
        return IntStream.range(0, count).mapToObj(i -> S7Address.parse("DB1.DBD" + 4 * i + ":REAL")).toList();
    }

    /** The items of all jobs: the first octet or number, and the number of octets. */
    private List<String> items() {
        return cpu.jobs.stream().flatMap(j -> Variables.items(j).stream())
                .map(i -> (i.area() < 0x80 ? i.address() : i.address() / 8) + "+" + i.valueOctets()).toList();
    }

    private List<ReadResult> read(S7Client client, ReadPlan plan) {
        cpu.jobs.clear();
        return S7ClientTest.get(client.read(plan));
    }

    private static void same(List<ReadResult> a, List<ReadResult> b) {
        assertThat(a).hasSameSizeAs(b);
        for (int i = 0; i < a.size(); i++) {
            assertThat(a.get(i).address()).isEqualTo(b.get(i).address());
            assertThat(a.get(i).octets()).as(a.get(i).toString()).isEqualTo(b.get(i).octets());
            assertThat(a.get(i).isSuccess()).isEqualTo(b.get(i).isSuccess());
            if (a.get(i).isSuccess()) {
                assertThat(a.get(i).value()).isEqualTo(b.get(i).value());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void neighboursNeedFewMessages(boolean ranges) {
        List<S7Address> list = reals(200);
        try (S7Client client = cpu.client().rangeReads(ranges).build()) {
            List<ReadResult> single = S7ClientTest.get(client.readAll(list));
            int before = cpu.jobs.size();
            Instant start = Instant.now().minusMillis(1);
            List<ReadResult> planned = read(client, ReadPlan.of(list));
            assertThat(cpu.jobs).hasSize(2).hasSizeLessThan(before);
            same(planned, single);
            assertThat(planned).allMatch(r -> r.time().isAfter(start) && r.message().isPresent());
            assertThat(planned.stream().map(r -> r.message().getAsInt()).distinct()).hasSize(2);
            assertThat(planned.get(0).message()).isEqualTo(planned.get(1).message());
        }
    }

    @Test
    void theValuesAreThoseOfSingleReads() {
        List<S7Address> list = new java.util.ArrayList<>(addresses("DB1.DBX3.5", "DB1.DBX3.6", "DB1.DBX2.7:BOOL[4]",
                "DB1.DBW10:INT[3]", "DB1.DBB12", "DB1.DBB12", "MB4", "MX4.1", "MW6", "T1", "T3", "C2", "C4:COUNTER[2]",
                "DB1.DBB1000:BYTE[700]", "DB1.DBB1700", "DB1.DBD4998", "DB7.DBB0"));
        Collections.shuffle(list, new Random(1));
        try (S7Client client = cpu.client().build()) {
            List<ReadResult> single = S7ClientTest.get(client.readAll(list));
            for (int gap : new int[] {0, 1, 16, 65_535}) {
                same(read(client, ReadPlan.builder(list).maxGap(gap).build()), single);
            }
            int large = list.indexOf(S7Address.parse("DB1.DBB1000:BYTE[700]"));
            assertThat(single.get(large).message()).isEmpty(); // It needs two messages.
            assertThat(read(client, ReadPlan.of(List.of()))).isEmpty();
        }
    }

    @Test
    void theSettingsOfTheBlocks() {
        try (S7Client client = cpu.client().build()) {
            List<S7Address> list = addresses("DB1.DBB0", "DB1.DBB17", "DB1.DBB35");
            read(client, ReadPlan.of(list));
            assertThat(items()).containsExactly("0+18", "35+1"); // Gaps of 16 and 17 octets.
            read(client, ReadPlan.builder(list).maxGap(17).build());
            assertThat(items()).containsExactly("0+36");
            read(client, ReadPlan.builder(list).maxGap(17).maxBlock(20).build());
            assertThat(items()).containsExactly("0+18", "35+1");
            read(client, ReadPlan.of(addresses("PB0", "PB1")));
            assertThat(items()).hasSize(2); // The periphery is never merged.
            read(client, ReadPlan.of(addresses("T1", "T9", "T20")));
            assertThat(items()).containsExactly("1+18", "20+2");
        }
        ReadPlan plan = ReadPlan.builder(reals(2)).maxGap(3).maxBlock(9).build();
        assertThat(plan.maxGap()).isEqualTo(3);
        assertThat(plan.maxBlock()).isEqualTo(9);
        for (Runnable bad : List.<Runnable>of(() -> ReadPlan.builder(List.of()).maxGap(-1),
                () -> ReadPlan.builder(List.of()).maxBlock(0), () -> ReadPlan.builder(List.of()).maxGap(65_536),
                () -> ReadPlan.of(Collections.nCopies(10_001, S7Address.parse("MB0"))))) {
            assertThatIllegalArgumentException().isThrownBy(bad::run);
        }
    }

    @Test
    void theBlocksFollowTheMessageLength() throws IOException {
        ReadPlan plan = ReadPlan.of(reals(200));
        try (S7Client client = cpu.client().retryReads(true).build()) {
            read(client, plan);
            assertThat(cpu.jobs).hasSize(2);
            grant(240);
            cpu.closeConnections();
            List<ReadResult> r = read(client, plan);
            assertThat(r).allMatch(ReadResult::isSuccess);
            read(client, plan);
            assertThat(cpu.jobs).hasSize(4).allMatch(j -> Variables.items(j).get(0).valueOctets() <= 222);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRefusedBlockIsReadOneByOne(boolean ranges) throws IOException {
        cpu.memory.put(2, new byte[10]);
        ReadPlan plan = ReadPlan.of(addresses("DB2.DBW0", "DB2.DBW8", "DB2.DBW10", "DB1.DBB0"));
        try (S7Client client = cpu.client().rangeReads(ranges).build()) {
            if (ranges) { // The test CPU has no ranges after the end of a block: the longer block does not exist.
                cpu.memory.remove(2);
                List<ReadResult> r = read(client, plan);
                assertThat(r).extracting(ReadResult::isSuccess).containsExactly(false, false, false, true);
                return;
            }
            List<ReadResult> r = read(client, plan);
            assertThat(r).extracting(ReadResult::isSuccess).containsExactly(true, true, false, true);
            assertThat(r.get(2).failure().orElseThrow()).isInstanceOf(S7ItemException.class)
                    .hasMessageContaining("DB2.DBW10");
            assertThat(cpu.jobs).hasSize(2);
            read(client, plan); // Remembered.
            assertThat(cpu.jobs).hasSize(1);
            assertThat(Variables.items(cpu.jobs.get(0))).extracting(Item::valueOctets).containsExactly(1, 2, 2, 2);
            cpu.memory.put(2, new byte[20]);
            plan.forgetRefusals();
            assertThat(read(client, plan)).allMatch(ReadResult::isSuccess);
            assertThat(items()).containsExactlyInAnyOrder("0+12", "0+1");
            // A new connection forgets it too.
            cpu.memory.put(2, new byte[10]);
            read(client, plan);
            cpu.closeConnections();
            cpu.memory.put(2, new byte[20]);
            S7ClientTest.get(client.connect().exceptionally(e -> null));
            for (int i = 0; i < 100 && cpu.connects.size() < 2; i++) {
                read(client, plan);
            }
            assertThat(read(client, plan)).allMatch(ReadResult::isSuccess);
            assertThat(items()).hasSize(2);
        }
    }

    @Test
    void aRefusedJobIsNotARefusedBlock() {
        cpu.tamper = p -> p.answer(0x8104, com.monindo.protocol.s7comm.S7Data.empty(),
                com.monindo.protocol.s7comm.S7Data.empty());
        ReadPlan plan = ReadPlan.of(reals(10));
        try (S7Client client = cpu.client().build()) {
            assertThat(read(client, plan)).allMatch(r -> r.failure().orElseThrow() instanceof S7ErrorException);
            assertThat(cpu.jobs).hasSize(1);
            cpu.tamper = p -> p;
            assertThat(read(client, plan)).allMatch(ReadResult::isSuccess);
            assertThat(items()).containsExactly("0+40");
        }
    }

    @Test
    void aWatchUsesAPlan() throws Exception {
        CountDownLatch seen = new CountDownLatch(200);
        try (S7Client client = cpu.client().build();
                Watch watch = client.watch(ReadPlan.of(reals(200)), Duration.ofSeconds(20), r -> seen.countDown())) {
            assertThat(seen.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(cpu.jobs).hasSize(2);
        }
    }
}

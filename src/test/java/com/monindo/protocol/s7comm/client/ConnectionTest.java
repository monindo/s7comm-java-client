package com.monindo.protocol.s7comm.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.CpuState;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.DeviceProfile;
import com.monindo.protocol.s7comm.FailureClass;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.codec.ModeTransitions;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class ConnectionTest {

    private static final Duration LONG = Duration.ofMinutes(5);
    private FakeCpu cpu;

    @BeforeEach
    void start() throws IOException {
        cpu = new FakeCpu();
    }

    @AfterEach
    void stop() throws IOException {
        cpu.close();
    }

    private static S7Exception failure(CompletionStage<?> stage) {
        return (S7Exception) catchThrowable(() -> S7ClientTest.get(stage)).getCause();
    }

    private static void until(BooleanSupplier done) throws InterruptedException {
        while (!done.getAsBoolean()) {
            Thread.sleep(2); // The time limit of the class ends a test that fails.
        }
    }

    private static ClientLimits connectWithin(Duration time) {
        ClientLimits d = ClientLimits.defaults();
        return new ClientLimits(d.parallelJobs(), d.queuedJobs(), d.requestTimeout(), time, d.pduLength(),
                d.answerOctets());
    }

    // ---- The address

    @Test
    void theResolverGivesTheAddressOfEachConnection() throws Exception {
        List<String> asked = new CopyOnWriteArrayList<>();
        List<Boolean> virtual = new CopyOnWriteArrayList<>();
        try (S7Client client = S7Client.builder("press.invalid").port(cpu.port()).addressResolver(host -> {
            asked.add(host);
            virtual.add(Thread.currentThread().isVirtual());
            return InetAddress.getLoopbackAddress();
        }).build()) {
            assertThat(asked).isEmpty();
            S7ClientTest.get(client.read("DB1.DBB0"));
            S7ClientTest.get(client.read("DB1.DBB0"));
            assertThat(asked).containsExactly("press.invalid");
            cpu.closeConnections();
            until(() -> !client.isConnected());
            S7ClientTest.get(client.read("DB1.DBB0"));
            assertThat(asked).hasSize(2);
            assertThat(virtual).containsOnly(true);
        }
    }

    @Test
    void theResolverCanRefuse() {
        IOException outside = new IOException("outside the network of the devices");
        for (AddressResolver bad : List.<AddressResolver>of(h -> {
            throw outside;
        }, h -> {
            throw new IllegalStateException("x");
        }, h -> null)) {
            try (S7Client client = cpu.client().addressResolver(bad).build()) {
                S7Exception e = failure(client.write("DB1.DBB0", S7Value.of(com.monindo.protocol.s7comm.S7Type.BYTE, 1)));
                assertThat(e).isInstanceOf(ConnectionClosedException.class).hasMessageContaining("address resolver");
                assertThat(e.delivery()).isEqualTo(Delivery.NOT_SENT);
            }
        }
        try (S7Client client = cpu.client().addressResolver(h -> {
            throw outside;
        }).build()) {
            assertThat(failure(client.connect())).hasCause(outside);
        }
        try (S7Client client = S7Client.builder("no-such-host.invalid").build()) {
            assertThat(failure(client.connect())).hasMessageContaining("unknown host");
        }
        assertThat(cpu.connects).isEmpty();
    }

    @Test
    void aSlowResolverBlocksNothingAndRunsOnce() throws Exception {
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        try (S7Client client = cpu.client().limits(connectWithin(Duration.ofMillis(100))).addressResolver(h -> {
            calls.incrementAndGet();
            most.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                go.await();
            } catch (InterruptedException e) {
                throw new IOException(e);
            } finally {
                running.decrementAndGet();
            }
            return InetAddress.getLoopbackAddress();
        }).build()) {
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(S7TimeoutException.class);
            assertThat(failure(client.read("DB1.DBB0"))).isInstanceOf(S7TimeoutException.class);
            assertThat(calls).hasValue(1);
            go.countDown();
            S7ClientTest.get(client.read("DB1.DBB0"));
            assertThat(most).hasValue(1);
        }
    }

    // ---- The profile

    private Tsap called(S7Client.Builder builder) {
        cpu.connects.clear();
        try (S7Client client = builder.build()) {
            S7ClientTest.get(client.connect());
        }
        return new Tsap((int) cpu.connects.get(0).called().unsigned(0, 2));
    }

    @Test
    void aProfileGivesTheSlotAndAnExplicitSettingWins() {
        assertThat(called(cpu.client())).isEqualTo(Tsap.parse("01.01"));
        assertThat(called(cpu.client().profile(DeviceProfile.S7_300))).isEqualTo(Tsap.parse("01.02"));
        assertThat(called(cpu.client().profile(DeviceProfile.S7_1500))).isEqualTo(Tsap.parse("01.01"));
        assertThat(called(cpu.client().rackSlot(0, 3).profile(DeviceProfile.S7_300))).isEqualTo(Tsap.parse("01.03"));
        assertThat(called(cpu.client().profile(DeviceProfile.S7_400).rackSlot(1, 3))).isEqualTo(Tsap.parse("01.23"));
        assertThat(called(cpu.client().tsaps(Tsap.parse("03.00"), Tsap.parse("02.00")).profile(DeviceProfile.LOGO)))
                .isEqualTo(Tsap.parse("02.00"));
        assertThatIllegalStateException().isThrownBy(() -> cpu.client().profile(DeviceProfile.S7_400).build())
                .withMessageContaining("rackSlot");
        for (DeviceProfile p : List.of(DeviceProfile.S7_200, DeviceProfile.LOGO)) {
            assertThatIllegalStateException().isThrownBy(() -> cpu.client().profile(p).build())
                    .withMessageContaining("tsaps");
        }
    }

    // ---- The state and the delay

    @Test
    void theApplicationEndsAConnectionButNotTheClient() {
        try (S7Client client = cpu.client().reconnectDelay(LONG, LONG).build()) {
            assertThat(client.isConnected()).isFalse();
            S7ClientTest.get(client.disconnect()); // Nothing to end.
            S7ClientTest.get(client.connect());
            assertThat(client.isConnected()).isTrue();
            cpu.tamper = p -> null;
            CompletionStage<S7Value> waits = client.read("DB1.DBB0");
            while (cpu.jobs.isEmpty()) {
                Thread.onSpinWait();
            }
            S7ClientTest.get(client.disconnect());
            assertThat(client.isConnected()).isFalse();
            assertThat(failure(waits)).isInstanceOf(ConnectionClosedException.class)
                    .extracting(e -> ((S7Exception) e).delivery()).isEqualTo(Delivery.UNKNOWN);
            cpu.tamper = p -> p;
            S7ClientTest.get(client.read("DB1.DBB0")); // No delay: it was no failure.
            assertThat(cpu.connects).hasSize(2);
            client.close();
            assertThat(client.isConnected()).isFalse();
            S7ClientTest.get(client.disconnect());
        }
    }

    @Test
    void aRequestDuringTheDelayFailsAtOnce() {
        cpu.confirm = c -> null;
        List<DiagnosticEvent> events = new CopyOnWriteArrayList<>();
        try (S7Client client = cpu.client().reconnectDelay(LONG, LONG).diagnostics(events::add).build()) {
            S7Exception first = failure(client.read("DB1.DBB0"));
            assertThat(first).isInstanceOf(ConnectionRefusedException.class);
            S7Exception second = failure(client.read("DB1.DBB0"));
            assertThat(second).isInstanceOf(ConnectionClosedException.class).hasMessageContaining("reconnectDelay")
                    .hasCause(first);
            assertThat(second.delivery()).isEqualTo(Delivery.NOT_SENT);
            assertThat(second.failureClass()).isEqualTo(FailureClass.CONNECTION);
            assertThat(second.hints()).isEqualTo(first.hints());
            assertThat(cpu.connects).hasSize(1);
            assertThat(events).anyMatch(e -> e.detail().contains("reconnectDelay"));
            failure(client.connect()); // The application wants it now.
            assertThat(cpu.connects).hasSize(2);
            cpu.confirm = c -> c;
            S7ClientTest.get(client.connect());
            S7ClientTest.get(client.read("DB1.DBB0"));
        }
    }

    @Test
    void onlyAConnectionWithoutAnAnswerCausesADelay() throws Exception {
        try (S7Client client = cpu.client().reconnectDelay(LONG, LONG).build()) {
            for (int i = 0; i < 3; i++) {
                S7ClientTest.get(client.read("DB1.DBB0"));
                cpu.closeConnections();
                until(() -> !client.isConnected());
            }
            assertThat(cpu.connects).hasSize(3);
            cpu.closeOnJob = true;
            assertThat(failure(client.read("DB1.DBB0")).delivery()).isEqualTo(Delivery.UNKNOWN);
            assertThat(failure(client.read("DB1.DBB0")).delivery()).isEqualTo(Delivery.NOT_SENT);
            assertThat(cpu.connects).hasSize(4);
        }
    }

    /** The delay that the client announces after each of some failures, in ms. */
    private List<Long> delays(double jitter, int failures) {
        cpu.confirm = c -> null;
        List<Long> all = new ArrayList<>();
        try (S7Client client = cpu.client().reconnectDelay(Duration.ofSeconds(100), Duration.ofSeconds(300))
                .reconnectJitter(jitter).build()) {
            for (int i = 0; i < failures; i++) {
                failure(client.connect());
                all.add(Long.parseLong(failure(client.read("DB1.DBB0")).getMessage().replaceAll("\\D*(\\d+) ms.*", "$1")));
            }
        }
        return all;
    }

    @Test
    void theDelayDoublesToItsBoundAndHasARandomPart() {
        List<Long> plain = delays(0, 4);
        long[] expected = {100_000, 200_000, 300_000, 300_000};
        for (int i = 0; i < expected.length; i++) {
            assertThat(plain.get(i)).isBetween(expected[i] - 5_000, expected[i]);
        }
        List<Long> random = delays(1, 12);
        assertThat(random.get(0)).isBetween(95_000L, 200_000L);
        assertThat(random.subList(2, 12)).allMatch(d -> d > 295_000 && d <= 600_000);
        assertThat(random.subList(2, 12).stream().map(d -> d / 10_000).distinct().count()).isGreaterThan(2);
        for (Consumer<S7Client.Builder> bad : List.<Consumer<S7Client.Builder>>of(b -> b.reconnectJitter(-0.1),
                b -> b.reconnectJitter(1.1), b -> b.reconnectJitter(Double.NaN),
                b -> b.reconnectDelay(Duration.ofSeconds(2), Duration.ofSeconds(1)),
                b -> b.reconnectDelay(Duration.ofSeconds(-1), LONG),
                b -> b.reconnectDelay(LONG, Duration.ofHours(2)))) {
            assertThatIllegalArgumentException().isThrownBy(() -> bad.accept(cpu.client()));
        }
    }

    @Test
    void afterTheDelayARequestConnects() throws Exception {
        cpu.confirm = c -> null;
        try (S7Client client = cpu.client().reconnectDelay(Duration.ofMillis(20), Duration.ofMillis(20)).build()) {
            failure(client.read("DB1.DBB0"));
            cpu.confirm = c -> c;
            Thread.sleep(60);
            S7ClientTest.get(client.read("DB1.DBB0"));
        }
    }

    // ---- The state of the CPU

    @Test
    void theApplicationGetsTheStateOfTheCpu() throws Exception {
        List<ModeTransition> seen = new CopyOnWriteArrayList<>();
        try (S7Client client = cpu.client().onModeTransition(e -> {
            seen.add(e);
            throw new IllegalStateException("a receiver that fails");
        }).build()) {
            S7ClientTest.get(client.connect());
            long start = System.nanoTime();
            for (int i = 0; i < 200; i++) {
                cpu.push(ModeTransitions.encode(i % 2 == 0 ? CpuState.RUN : CpuState.HOLD));
            }
            cpu.push(new Pdu(Pdu.USER_DATA, 0, 0, S7Data.ofHex("01001010"), S7Data.empty())); // Too short.
            cpu.push(ModeTransitions.encode(CpuState.STOP));
            until(() -> !seen.isEmpty() && seen.get(seen.size() - 1).state() == CpuState.STOP);
            long tenths = (System.nanoTime() - start) / 100_000_000;
            assertThat(seen.size()).isLessThanOrEqualTo((int) tenths + 1);
            assertThat(seen.get(0).state()).isEqualTo(CpuState.RUN);
            S7ClientTest.get(client.read("DB1.DBB0"));
            assertThat(cpu.connects).hasSize(1);
        }
    }

    @Test
    void withoutAReceiverTheMessageNamesTheSetting() throws Exception {
        List<DiagnosticEvent> events = new CopyOnWriteArrayList<>();
        try (S7Client client = cpu.client().diagnostics(events::add).build()) {
            S7ClientTest.get(client.connect());
            cpu.push(ModeTransitions.encode(CpuState.STOP));
            until(() -> events.stream().anyMatch(e -> e.detail().contains("onModeTransition")));
            S7ClientTest.get(client.read("DB1.DBB0"));
        }
    }

    // ---- Shared threads

    @Test
    void clientsOnOneThreadStayIndependent() throws Exception {
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        try (FakeCpu silent = new FakeCpu(); ClientThreads threads = ClientThreads.create();
                S7Client a = cpu.client().threads(threads).build();
                S7Client b = cpu.client().threads(threads).build();
                S7Client c = silent.client().threads(threads).build()) {
            silent.tamper = p -> null;
            CompletableFuture<S7Value> lost = c.read("DB1.DBB0").toCompletableFuture();
            CompletableFuture<Void> callback = a.read("DB1.DBB0").toCompletableFuture().thenAcceptAsync(v -> {
                blocked.countDown();
                try {
                    end.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, Runnable::run);
            assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
            S7ClientTest.get(b.read("DB1.DBB0"));
            Watch watch = c.watch(List.of(com.monindo.protocol.s7comm.S7Address.parse("DB1.DBB0")), Duration.ofMillis(5),
                    new WatchListener() {
                        @Override
                        public void changed(ReadResult result) {
                            reads.incrementAndGet();
                        }

                        @Override
                        public void failed(S7Exception failure) {
                            reads.incrementAndGet();
                        }
                    });
            c.close();
            assertThat(failure(lost)).isInstanceOf(ConnectionClosedException.class);
            assertThat(failure(c.read("DB1.DBB0")).delivery()).isEqualTo(Delivery.NOT_SENT);
            Thread.sleep(50);
            int before = reads.get();
            Thread.sleep(100);
            assertThat(reads).hasValue(before); // The watch ended with its client.
            watch.close();
            S7ClientTest.get(b.read("DB1.DBB0"));
            end.countDown();
            S7ClientTest.get(callback);
            S7ClientTest.get(a.read("DB1.DBB0"));
            threads.close();
            assertThat(failure(a.read("DB1.DBB0"))).hasMessageContaining("closed");
            assertThatIllegalStateException().isThrownBy(() -> cpu.client().threads(threads).build());
            assertThat(threads.statistics().count(DiagnosticEvent.Type.HANDLER_ERROR)).isZero();
        }
    }

    @Test
    void closingTheThreadsEndsARequestThatStillResolves() {
        CountDownLatch end = new CountDownLatch(1);
        ClientThreads threads = ClientThreads.create();
        S7Client client = cpu.client().threads(threads).addressResolver(h -> {
            try {
                end.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return InetAddress.getLoopbackAddress();
        }).build();
        CompletionStage<S7Value> waits = client.read("DB1.DBB0");
        threads.close();
        assertThat(failure(waits).delivery()).isEqualTo(Delivery.NOT_SENT);
        end.countDown();
        client.close();
    }

    @Test
    void theCallbacksOfAClientStayInOrder() {
        Thread.UncaughtExceptionHandler before = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
        });
        try {
            var executor = new com.monindo.protocol.s7comm.client.internal.InOrder();
            List<Integer> seen = new ArrayList<>(); // Not safe for threads: only one task runs at a time.
            CompletableFuture<Void> done = new CompletableFuture<>();
            for (int i = 0; i < 1_000; i++) {
                int n = i;
                executor.execute(() -> {
                    seen.add(n);
                    if (n == 500) {
                        throw new IllegalStateException("a task that fails");
                    }
                });
            }
            executor.execute(() -> done.complete(null));
            S7ClientTest.get(done);
            assertThat(seen).hasSize(1_000).isSorted();
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(before);
        }
    }

    // ---- await

    @Test
    void awaitThrowsTheFailureItself() {
        try (S7Client client = cpu.client().build()) {
            assertThat(S7Client.await(client.read("DB1.DBB0")).asLong()).isZero();
            assertThatExceptionOfType(S7ItemException.class).isThrownBy(() -> S7Client.await(client.read("DB99.DBB0")));
        }
        IOException other = new IOException("x");
        assertThatExceptionOfType(CompletionException.class).isThrownBy(
                () -> S7Client.await(CompletableFuture.failedFuture(other))).withCause(other);
        Thread.currentThread().interrupt();
        assertThatExceptionOfType(CancellationException.class).isThrownBy(
                () -> S7Client.await(new CompletableFuture<>()));
        assertThat(Thread.interrupted()).isTrue();
    }
}

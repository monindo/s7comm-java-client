package com.monindo.protocol.s7comm.client.plus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PlusErrorException;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.client.FakePlusCpu;
import com.monindo.protocol.s7comm.kb.Requirement;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.PlusTypes;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Values that the CPU sends by itself, when something goes wrong. */
@Timeout(60)
class SymbolSubscriptionTest {

    private static final Duration CYCLE = Duration.ofMillis(100);
    private FakePlusCpu cpu;
    private S7PlusClient client;

    /** Writes each call down. */
    private static final class Log implements SymbolListener {
        final BlockingQueue<String> calls = new LinkedBlockingQueue<>();
        final BlockingQueue<S7Exception> failures = new LinkedBlockingQueue<>();

        @Override
        public void changed(SymbolResult r) {
            calls.add(r.name() + "=" + (r.isSuccess() ? r.value().count() > 1 ? "many" : r.value().elements().get(0)
                    : r.failure().orElseThrow().getClass().getSimpleName()));
        }

        @Override
        public void failed(S7Exception failure) {
            failures.add(failure);
            calls.add("failed");
        }

        @Override
        public void restarted() {
            calls.add("restarted");
        }

        @Override
        public void dropped(int count) {
            calls.add("dropped " + count);
        }

        String next() throws InterruptedException {
            String s = calls.poll(15, TimeUnit.SECONDS);
            assertThat(s).as("a call").isNotNull();
            return s;
        }

        void nothing() throws InterruptedException {
            assertThat(calls.poll(150, TimeUnit.MILLISECONDS)).isNull();
        }
    }

    private final Log log = new Log();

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

    private void set(long id, int value) {
        cpu.values.put(ItemAddress.of(Ids.DATA_BLOCK + 1, List.of(id)), PlusTypes.encode(S7Type.INT, 0, S7Value.int16(value)));
    }

    @Test
    void aWrongNameDoesNotStopTheOthers() throws Exception {
        get(client.subscribe(List.of("Tank.nothing", "Tank.count"), CYCLE, log));
        assertThat(log.next()).isEqualTo("Tank.nothing=S7SymbolException");
        assertThat(log.next()).isEqualTo("Tank.count=-7");
        log.nothing();
    }

    @Test
    @Requirement("REQ-PLUS-019")
    void aLongListTakesSeveralSubscriptions() throws Exception {
        SymbolSubscription s = get(client.subscribe(List.of("Line 1.counts", "Tank.count"), CYCLE, log));
        assertThat(cpu.subscriptions).hasSizeGreaterThan(1);
        assertThat(cpu.subscriptions.values().stream().mapToInt(x -> x.references.size()).sum()).isEqualTo(121);
        assertThat(List.of(log.next(), log.next())).containsExactlyInAnyOrder("Line 1.counts=many", "Tank.count=-7");
        log.nothing();
        assertThat(s.lastSign()).isAfter(Instant.now().minusSeconds(20));
        s.close();
        get(client.read("Tank.count"));
        assertThat(cpu.subscriptions).isEmpty();
    }

    @Test
    void allOrNothing() {
        cpu.mostSubscriptions = 2;
        assertThatThrownBy(() -> get(client.subscribe(List.of("Line 1.counts"), CYCLE, log)))
                .isInstanceOf(S7PlusErrorException.class);
        get(client.read("Tank.count"));
        assertThat(cpu.subscriptions).isEmpty();
        assertThat(log.calls).isEmpty();
        rebuild(cpu.client().limits(S7PlusProgramTest.limits(Duration.ofSeconds(5), 1, Duration.ofSeconds(10))));
        assertThatThrownBy(() -> get(client.subscribe(List.of("Line 1.counts"), CYCLE, log)))
                .isInstanceOf(OverloadException.class).hasMessageContaining("PlusLimits subscriptions");
    }

    @Test
    void tellsALossOnceThenTheStartThenAllValues() throws Exception {
        rebuild(cpu.client().callbackExecutor(Runnable::run));
        get(client.subscribe(List.of("Tank.count", "Tank.spare"), CYCLE, log));
        assertThat(List.of(log.next(), log.next())).containsExactlyInAnyOrder("Tank.count=-7", "Tank.spare=55");
        cpu.answerFunction = Ids.ERROR; // The next attempts fail.
        cpu.cut();
        assertThat(log.next()).isEqualTo("failed");
        Thread.sleep(1_500);
        assertThat(log.calls).isEmpty();
        cpu.answerFunction = 0;
        assertThat(log.next()).isEqualTo("restarted");
        assertThat(List.of(log.next(), log.next())).containsExactlyInAnyOrder("Tank.count=-7", "Tank.spare=55");
    }

    @Test
    @Requirement("REQ-PLUS-036")
    void aChangeOfTheProgramStartsItAgain() throws Exception {
        get(client.subscribe(List.of("Tank.count"), CYCLE, log));
        assertThat(log.next()).isEqualTo("Tank.count=-7");
        cpu.swapped = true;
        assertThat(get(client.read("Tank.count"))).isEqualTo(S7Value.int16(55));
        assertThat(log.next()).isEqualTo("failed");
        assertThat(log.next()).isEqualTo("restarted");
        assertThat(log.next()).isEqualTo("Tank.count=55");
        // The type of the first start stays the expected one.
        cpu.swapped = false;
        cpu.spareType = 4;
        get(client.subscribe(List.of("Tank.spare"), CYCLE, new Log()));
    }

    @Test
    void anErrorInAMessageMakesTheClientLookAtTheNames() throws Exception {
        get(client.subscribe(List.of("Tank.count"), CYCLE, log));
        assertThat(log.next()).isEqualTo("Tank.count=-7");
        cpu.swapped = true;
        cpu.publish(1);
        assertThat(log.next()).isEqualTo("Tank.count=S7PlusErrorException");
        assertThat(log.next()).isEqualTo("failed");
        assertThat(log.next()).isEqualTo("restarted");
        assertThat(log.next()).isEqualTo("Tank.count=55");
    }

    @Test
    void aTypeThatChangedIsAFailure() throws Exception {
        get(client.subscribe(List.of("Tank.spare"), CYCLE, log));
        assertThat(log.next()).isEqualTo("Tank.spare=55");
        cpu.spareType = 4;
        cpu.cut();
        assertThat(log.next()).isEqualTo("failed");
        assertThat(log.next()).isEqualTo("restarted");
        assertThat(log.next()).isEqualTo("Tank.spare=" + S7SymbolException.class.getSimpleName());
    }

    @Test
    @Requirement("REQ-PLUS-039")
    void aSilentCpuIsFound() throws Exception {
        rebuild(cpu.client().limits(S7PlusProgramTest.limits(Duration.ofSeconds(5), 8, Duration.ofMillis(200))));
        SymbolSubscription s = get(client.subscribe(List.of("Tank.count"), CYCLE, log));
        assertThat(log.next()).isEqualTo("Tank.count=-7");
        Instant first = s.lastSign();
        long end = System.nanoTime() + 10_000_000_000L;
        while (!s.lastSign().isAfter(first.plusMillis(300)) && System.nanoTime() < end) {
            Thread.sleep(20); // The value is the same: a read proves it.
        }
        assertThat(s.lastSign()).isAfter(first);
        assertThat(log.calls).isEmpty();
        set(10, 8); // The CPU does not tell this change.
        assertThat(log.next()).isEqualTo("failed");
        assertThat(log.failures.peek()).isInstanceOf(S7TimeoutException.class);
        assertThat(log.next()).isEqualTo("restarted");
        assertThat(log.next()).isEqualTo("Tank.count=8");
    }

    @Test
    void aSlowListenerGetsTheLatestValue() throws Exception {
        CountDownLatch busy = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService many = Executors.newFixedThreadPool(4);
        try {
            rebuild(cpu.client().callbackExecutor(many));
            Log slow = log;
            get(client.subscribe(List.of("Tank.count"), CYCLE, new SymbolListener() {
                @Override
                public void changed(SymbolResult r) {
                    busy.countDown();
                    try {
                        go.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    slow.changed(r);
                }

                @Override
                public void dropped(int count) {
                    slow.dropped(count);
                }
            }));
            busy.await(); // Before that, a new value replaces the first one.
            for (int i = 1; i <= 20; i++) {
                set(10, i);
                cpu.publish(1);
            }
            get(client.read("Tank.count")); // All messages are in.
            go.countDown();
            assertThat(log.next()).isEqualTo("Tank.count=-7");
            assertThat(log.next()).isEqualTo("dropped 19");
            assertThat(log.next()).isEqualTo("Tank.count=20");
            log.nothing();
        } finally {
            many.shutdownNow();
        }
    }
}

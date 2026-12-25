package com.monindo.protocol.s7comm.client.plus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PlusErrorException;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.S7ValueException;
import com.monindo.protocol.s7comm.client.FakePlusCpu;
import com.monindo.protocol.s7comm.client.PartialWriteException;
import com.monindo.protocol.s7comm.client.WriteNotVerifiedException;
import com.monindo.protocol.s7comm.kb.Requirement;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.PlusTypes;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Names while the program of the CPU changes, partial results and writes that must not go wrong. */
@Timeout(60)
class S7PlusProgramTest {

    private static final long COUNT = 10;
    private static final long SPARE = 15;
    private final BlockingQueue<ProgramChange> changes = new LinkedBlockingQueue<>();
    private FakePlusCpu cpu;
    private S7PlusClient client;

    @BeforeEach
    void start() throws Exception {
        cpu = new FakePlusCpu();
        client = cpu.client().onProgramChange(changes::add).build();
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        cpu.close();
    }

    private void rebuild(S7PlusClient.Builder b) {
        client.close();
        client = b.onProgramChange(changes::add).build();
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

    private long count(int function) {
        return cpu.requests.stream().filter(q -> q.function() == function).count();
    }

    /** The writes of values, without the one that opens a session. */
    private long writes() {
        return cpu.requests.stream().filter(q -> q.function() == Ids.SET_MULTI
                && PlusRequests.asked(q.body(), true).object() == 0).count();
    }

    @ParameterizedTest
    @ValueSource(longs = {ReturnValue.SOME_FAILED, ReturnValue.WRONG_CHECK, ReturnValue.NO_VARIABLE})
    @Requirement({"REQ-PLUS-033", "REQ-PLUS-036"})
    void aReadAfterAChangeGivesTheRightVariable(long error) throws Exception {
        cpu.checkError = error;
        SymbolResult first = get(client.readAll(List.of("Tank.count"))).get(0);
        assertThat(first.value()).isEqualTo(S7Value.int16(-7));
        assertThat(first.programChecked()).isTrue();
        cpu.swapped = true;
        List<SymbolResult> l = get(client.readAll(List.of("Tank.level", "Tank.count", "Tank.spare")));
        assertThat(l).extracting(x -> x.value().toString()).hasSize(3);
        assertThat(l.get(1).value()).isEqualTo(S7Value.int16(55));
        assertThat(l.get(2).value()).isEqualTo(S7Value.int16(-7));
        ProgramChange c = changes.poll(5, TimeUnit.SECONDS);
        assertThat(c.whileConnected()).isTrue();
        assertThat(count(Ids.EXPLORE)).isEqualTo(4);
        get(client.read("Tank.count"));
        assertThat(count(Ids.EXPLORE)).isEqualTo(4);
        assertThat(changes).isEmpty();
    }

    @Test
    @Requirement("REQ-PLUS-036")
    void aWriteAfterAChangeChangesNothingAndIsNotRepeated() throws Exception {
        get(client.read("Tank.count"));
        cpu.swapped = true;
        S7SymbolException e = failure(S7SymbolException.class, client.write("Tank.count", S7Value.int16(1)));
        assertThat(e.reason()).isEqualTo(S7SymbolException.Reason.PROGRAM_CHANGED);
        assertThat(e.delivery()).isEqualTo(Delivery.ANSWERED);
        assertThat(PlusTypes.decode(S7Type.INT, cpu.tank(COUNT))).isEqualTo(S7Value.int16(-7));
        assertThat(PlusTypes.decode(S7Type.INT, cpu.tank(SPARE))).isEqualTo(S7Value.int16(55));
        assertThat(writes()).isEqualTo(1);
        assertThat(changes.poll(5, TimeUnit.SECONDS)).isNotNull();
        get(client.write("Tank.count", S7Value.int16(1)));
        assertThat(PlusTypes.decode(S7Type.INT, cpu.tank(SPARE))).isEqualTo(S7Value.int16(1));
    }

    @Test
    void aChangeOfTheTypeIsNotAnotherValue() {
        Symbol spare = get(client.symbol("Tank.spare"));
        assertThat(get(client.read(spare))).isEqualTo(S7Value.int16(55));
        cpu.spareType = 4; // WORD
        assertThat(failure(S7SymbolException.class, client.read(spare)).reason())
                .isEqualTo(S7SymbolException.Reason.TYPE_CHANGED);
        S7SymbolException w = failure(S7SymbolException.class, client.write(spare, S7Value.int16(2)));
        assertThat(w.reason()).isEqualTo(S7SymbolException.Reason.TYPE_CHANGED);
        assertThat(w.delivery()).isEqualTo(Delivery.NOT_SENT);
        assertThat(writes()).isZero();
        assertThatThrownBy(() -> client.write(spare, S7Value.real(1))).isInstanceOf(S7ValueException.class);
        assertThatThrownBy(() -> client.writeVerified(spare, S7Value.real(1))).isInstanceOf(S7ValueException.class);
    }

    @Test
    @Requirement("REQ-PLUS-036")
    void aCpuWithAnotherRuleIsNotAskedAgainAndAgain() {
        get(client.read("Tank.count"));
        cpu.tamper = (q, a) -> (q.function() == Ids.GET_MULTI || q.function() == Ids.SET_MULTI)
                && PlusRequests.asked(q.body(), q.function() == Ids.SET_MULTI).addresses().stream().anyMatch(x -> x.check() != 0)
                ? PlusRequests.itemsAnswer(q.function() == Ids.SET_MULTI ? null : java.util.Map.of(),
                        java.util.Map.of(1, new ReturnValue(ReturnValue.WRONG_CHECK))) : a;
        for (int i = 0; i < 10; i++) {
            S7SymbolException e = failure(S7SymbolException.class, client.read("Tank.count"));
            assertThat(e).hasMessageContaining("sendChecksums");
        }
        assertThat(count(Ids.EXPLORE)).isEqualTo(4);
        assertThat(changes).isEmpty();
        assertThat(failure(S7SymbolException.class, client.write("Tank.count", S7Value.int16(1)))).isNotNull();
        rebuild(cpu.client().sendChecksums(false));
        SymbolResult r = get(client.readAll(List.of("Tank.count"))).get(0);
        assertThat(r.isSuccess()).isTrue();
        assertThat(r.programChecked()).isFalse();
    }

    @Test
    void aNewConnectionTellsAChange() throws Exception {
        get(client.read("Tank.count"));
        cpu.cut();
        get(client.connect());
        assertThat(get(client.read("Tank.count"))).isEqualTo(S7Value.int16(-7));
        assertThat(changes).isEmpty();
        cpu.swapped = true;
        get(client.disconnect());
        assertThat(client.isConnected()).isFalse();
        assertThat(get(client.read("Tank.count"))).isEqualTo(S7Value.int16(55));
        assertThat(client.isConnected()).isTrue();
        assertThat(changes.poll(5, TimeUnit.SECONDS).whileConnected()).isFalse();
    }

    @Test
    @Requirement({"REQ-PLUS-034", "REQ-PLUS-035"})
    void whatHasNoChecksumIsToldAndNotWritten() {
        SymbolResult r = get(client.readAll(List.of("Line 1.motor[2].speed"))).get(0);
        assertThat(r.value()).isEqualTo(S7Value.int16(1480));
        assertThat(r.programChecked()).isFalse();
        for (String name : List.of("Line 1.motor[2].speed", "Line 1.counts[3]", "Start")) {
            S7Value v = name.equals("Start") ? S7Value.bool(true) : S7Value.int16(1);
            S7SymbolException e = failure(S7SymbolException.class, client.write(name, v));
            assertThat(e.reason()).isEqualTo(S7SymbolException.Reason.PROGRAM_NOT_CHECKED);
            assertThat(e.delivery()).isEqualTo(Delivery.NOT_SENT);
            assertThat(e).hasMessageContaining("allowUncheckedWrites");
        }
        assertThat(writes()).isZero();
        cpu.checksums = false;
        rebuild(cpu.client());
        assertThat(get(client.readAll(List.of("Tank.count"))).get(0).programChecked()).isFalse();
        failure(S7SymbolException.class, client.writeVerified("Tank.count", S7Value.int16(1)));
        rebuild(cpu.client().allowUncheckedWrites(true));
        get(client.write("Line 1.motor[2].speed", S7Value.int16(1)));
        get(client.write("Tank.count", S7Value.int16(1)));
        assertThat(writes()).isEqualTo(2);
    }

    @Test
    void oneWrongNameFailsAlone() {
        List<SymbolResult> l = get(client.readAll(List.of("Tank.level", "Tank.nothing", "a..b", "Tank", "Tank.odd",
                "Tank.count")));
        assertThat(l.get(0).isSuccess() && l.get(5).isSuccess()).isTrue();
        assertThat(l.subList(1, 5)).extracting(x -> ((S7SymbolException) x.failure().orElseThrow()).reason())
                .containsExactly(S7SymbolException.Reason.NOT_FOUND, S7SymbolException.Reason.BAD_NAME,
                        S7SymbolException.Reason.NOT_A_VARIABLE, S7SymbolException.Reason.TYPE_NOT_SUPPORTED);
        assertThat(l.get(1).attempted()).isFalse();
        assertThat(l.get(1).point()).isEqualTo("Tank.nothing");
        assertThat(l.get(1).octets()).isEmpty();
        assertThat(l.get(0).attempted()).isTrue();
        assertThat(l.get(0).octets()).contains(S7Data.ofHex("000e41480000"));
        assertThat(l.get(0).message()).isEqualTo(l.get(5).message()).isPresent();
        assertThat(l.get(0).time()).isNotNull();
    }

    @Test
    void aLostRequestFailsItsOwnNames() {
        rebuild(cpu.client().limits(limits(Duration.ofMillis(500), 8, Duration.ofSeconds(10))));
        get(client.read("Tank.level"));
        cpu.tamper = (q, a) -> q.function() == Ids.GET_MULTI
                && PlusRequests.asked(q.body(), false).addresses().stream().anyMatch(x -> x.ids().equals(List.of(9L, 60L)))
                ? null : a;
        List<String> names = new java.util.ArrayList<>(List.of("Tank.level"));
        IntStream.rangeClosed(1, 120).forEach(i -> names.add("Line 1.counts[" + i + "]"));
        List<SymbolResult> l = get(client.readAll(names));
        assertThat(l).hasSize(121);
        assertThat(l.subList(0, 20)).allMatch(SymbolResult::isSuccess);
        assertThat(l.get(61).failure().orElseThrow()).isInstanceOf(S7TimeoutException.class);
        assertThat(l.get(120).failure().orElseThrow().delivery()).isEqualTo(Delivery.NOT_SENT);
        assertThat(l.get(120).attempted()).isFalse();
    }

    @Test
    void withoutAConnectionEachNameHasItsFailure() throws Exception {
        cpu.close();
        List<SymbolResult> l = get(client.readAll(List.of("Tank.level", "Tank.count")));
        assertThat(l).hasSize(2).noneMatch(SymbolResult::isSuccess);
        assertThat(l.get(1).failure().orElseThrow()).isInstanceOf(ConnectionClosedException.class);
        assertThatThrownBy(() -> l.get(0).value()).isInstanceOf(ConnectionClosedException.class);
    }

    @Test
    void aLongArrayNeedsPermissionAndStopsAtAFailure() {
        S7Value many = S7Value.of(S7Type.INT, Collections.nCopies(120, 5));
        rebuild(cpu.client().allowUncheckedWrites(true));
        assertThat(failure(OverloadException.class, client.write("Line 1.counts", many)))
                .hasMessageContaining("allowSplitWrites");
        assertThat(failure(OverloadException.class, client.writeVerified("Line 1.counts", many))).isNotNull();
        assertThat(writes()).isZero();
        rebuild(cpu.client().allowUncheckedWrites(true).allowSplitWrites(true));
        cpu.tamper = (q, a) -> q.function() == Ids.SET_MULTI && writes() == 2
                ? PlusRequests.itemsAnswer(null, java.util.Map.of(1, new ReturnValue(ReturnValue.DENIED))) : a;
        PartialWriteException e = failure(PartialWriteException.class, client.write("Line 1.counts", many));
        assertThat(e.confirmedOctets()).isPositive().isLessThan(e.totalOctets());
        assertThat(e.getCause()).isInstanceOf(S7PlusErrorException.class);
        assertThat(writes()).isEqualTo(2); // The third part stayed here.
        assertThat(cpu.value(ItemAddress.of(Ids.DATA_BLOCK + 2, List.of(9L, 119L))).asNumber()).isEqualTo(119);
    }

    @Test
    void notANumberNeedsPermission() {
        assertThatThrownBy(() -> client.write("Tank.level", S7Value.real(Float.NaN))).isInstanceOf(S7ValueException.class)
                .hasMessageContaining("allowNonFiniteWrites");
        assertThatThrownBy(() -> client.write(S7Address.parse("DB1.DBD0:REAL"), S7Value.real(Float.NaN)))
                .isInstanceOf(S7ValueException.class);
        rebuild(cpu.client().allowNonFiniteWrites(true));
        assertThat(get(client.writeVerified("Tank.level", S7Value.real(Float.NaN))).asDouble()).isNaN();
    }

    @Test
    void aVerifiedWriteReadsBackBeforeOtherRequests() {
        Symbol level = get(client.symbol("Tank.level"));
        CompletionStage<S7Value> v = client.writeVerified(level, level.value(new BigDecimal("0.5")));
        CompletionStage<S7Value> later = client.read("Tank.count");
        assertThat(get(v).asDecimal()).isEqualByComparingTo("0.5");
        get(later);
        List<Integer> order = cpu.requests.stream().map(q -> q.function()).toList();
        int write = order.lastIndexOf(Ids.SET_MULTI);
        assertThat(order.get(write + 1)).isEqualTo(Ids.GET_MULTI);
        assertThat(PlusRequests.asked(cpu.requests.get(write + 1).body(), false).addresses().get(0).ids()).containsExactly(9L);
        get(client.writeVerified("Tank.name", S7Value.of(S7Type.STRING, "oil")));
        // The program resets the variable.
        cpu.tamper = (q, a) -> {
            if (q.function() == Ids.SET_MULTI) {
                cpu.values.put(ItemAddress.of(Ids.DATA_BLOCK + 1, List.of(9L)), PlusTypes.encode(S7Type.REAL, 0, S7Value.real(0)));
            }
            return a;
        };
        WriteNotVerifiedException e = failure(WriteNotVerifiedException.class,
                client.writeVerified("Tank.level", S7Value.real(3)));
        assertThat(e.readBack().orElseThrow()).isEqualTo(S7Value.real(0));
        // The read fails, the write arrived.
        cpu.tamper = (q, a) -> q.function() == Ids.GET_MULTI
                ? PlusRequests.itemsAnswer(java.util.Map.of(), java.util.Map.of(1, new ReturnValue(ReturnValue.DENIED))) : a;
        e = failure(WriteNotVerifiedException.class, client.writeVerified("Tank.level", S7Value.real(3)));
        assertThat(e.readBack()).isEmpty();
        assertThatThrownBy(() -> level.value(new BigDecimal("1e99"))).isInstanceOf(S7ValueException.class);
        Symbol array = get(client.symbol("Line 1.counts"));
        assertThatThrownBy(() -> array.value(BigDecimal.ONE)).isInstanceOf(S7ValueException.class);
    }

    @Test
    void aVerifiedWriteOfAnAddress() {
        S7Address word = S7Address.parse("DB1.DBW4");
        assertThat(get(client.writeVerified(word, S7Value.of(S7Type.WORD, 9))).asLong()).isEqualTo(9);
        cpu.tamper = (q, a) -> q.function() == Ids.GET_MULTI
                ? PlusRequests.itemsAnswer(java.util.Map.of(1, PlusValue.blob(S7Data.ofHex("0001"))), java.util.Map.of()) : a;
        WriteNotVerifiedException e = failure(WriteNotVerifiedException.class,
                client.writeVerified(word, S7Value.of(S7Type.WORD, 9)));
        assertThat(e.readBack().orElseThrow().asLong()).isEqualTo(1);
        cpu.tamper = (q, a) -> q.function() == Ids.GET_MULTI
                ? PlusRequests.itemsAnswer(java.util.Map.of(), java.util.Map.of(1, new ReturnValue(ReturnValue.DENIED))) : a;
        e = failure(WriteNotVerifiedException.class, client.writeVerified(word, S7Value.of(S7Type.WORD, 9)));
        assertThat(e.readBack()).isEmpty();
    }

    @Test
    void aWriteIsSentOnceWhenTheConnectionEnds() {
        get(client.read("Tank.count"));
        cpu.closeOnRequest = true;
        S7Exception e = failure(ConnectionClosedException.class, client.write("Tank.count", S7Value.int16(1)));
        assertThat(e.delivery()).isEqualTo(Delivery.UNKNOWN);
        cpu.closeOnRequest = false;
        get(client.connect());
        assertThat(writes()).isEqualTo(1);
    }

    @Test
    void aPlanFindsItsVariablesOnceForEachProgram() {
        SymbolPlan plan = SymbolPlan.of(List.of(get(client.symbol("Tank.count")), get(client.symbol("Tank.spare")),
                new Symbol("Tank.lost", S7Type.INT, 0, List.of())));
        assertThat(plan.symbols()).hasSize(3);
        for (int i = 0; i < 3; i++) {
            List<SymbolResult> l = get(client.read(plan));
            assertThat(l.get(0).value()).isEqualTo(S7Value.int16(-7));
            assertThat(l.get(2).isSuccess()).isFalse();
        }
        cpu.swapped = true;
        assertThat(get(client.read(plan)).get(0).value()).isEqualTo(S7Value.int16(55));
        cpu.spareType = 4;
        assertThat(((S7SymbolException) get(client.read(plan)).get(1).failure().orElseThrow()).reason())
                .isEqualTo(S7SymbolException.Reason.TYPE_CHANGED);
    }

    @Test
    void browsesOneLevelInSteps() {
        PlusLimits d = PlusLimits.defaults();
        rebuild(cpu.client().limits(new PlusLimits(d.requestTimeout(), d.browseTimeout(), d.connectTimeout(), d.answerOctets(),
                d.queuedRequests(), d.listedSymbols(), 2, d.subscriptions(), d.quietCheck())));
        BrowsePage top = get(client.browse());
        assertThat(top.nodes()).extracting(SymbolNode::name).containsExactly("Tank", "\"Line 1\"");
        assertThat(top.nodes()).allMatch(n -> n.kind() == SymbolNode.Kind.DATA_BLOCK && n.kind().hasEntries());
        BrowsePage tags = get(client.browse("", top.next().orElseThrow()));
        assertThat(tags.nodes()).extracting(SymbolNode::name).containsExactly("Start");
        assertThat(tags.next()).isEmpty();
        assertThat(tags.nodes().get(0).notWritable()).isEmpty();
        SymbolNode odd = get(client.browse("Tank", 4)).nodes().get(0);
        assertThat(odd.kind()).isEqualTo(SymbolNode.Kind.NOT_SUPPORTED);
        assertThat(odd.symbol()).isEmpty();
        assertThat(odd.notWritable()).isPresent();
        List<SymbolNode> line = get(client.browse("Line 1", 0)).nodes();
        assertThat(line.get(0).typeText()).isEqualTo("Array[1..120] of INT");
        assertThat(line.get(1).kind()).isEqualTo(SymbolNode.Kind.STRUCTURE_ARRAY);
        SymbolNode motor = get(client.browse(line.get(1).name(), 1)).nodes().get(0);
        assertThat(motor.name()).isEqualTo("\"Line 1\".motor[2]");
        assertThat(motor.kind()).isEqualTo(SymbolNode.Kind.STRUCTURE);
        assertThat(get(client.browse(motor.name(), 0)).nodes().get(0).symbol().orElseThrow().type()).isEqualTo(S7Type.INT);
        assertThat(get(client.browse("Tank", 99)).nodes()).isEmpty();
        assertThat(failure(S7SymbolException.class, client.browse("Tank.level", 0))).isNotNull();
        assertThatThrownBy(() -> client.browse("", -1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(count(Ids.EXPLORE)).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 0xAC0, 0xFF8})
    @Requirement("REQ-PLUS-040")
    void flagsDoNotDecideAboutAWrite(int flags) {
        cpu.flags = flags;
        assertThat(get(client.browse("Tank", 1)).nodes().get(0).notWritable()).isEmpty();
        assertThat(get(client.writeVerified("Tank.count", S7Value.int16(3)))).isEqualTo(S7Value.int16(3));
    }

    @Test
    void namesAsText() {
        assertThat(SymbolName.quote("a.b")).isEqualTo("\"a.b\"");
        assertThat(SymbolName.normalize("\"Tank\".\"level\"")).isEqualTo("Tank.level");
        assertThatThrownBy(() -> SymbolName.normalize("a..b")).isInstanceOf(S7SymbolException.class);
        assertThatThrownBy(() -> SymbolName.parse("")).isInstanceOf(S7SymbolException.class);
        assertThatThrownBy(() -> SymbolName.quote("")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SymbolName.of(List.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theCharacterSetOfTexts() {
        rebuild(cpu.client().textCharset(Charset.forName("windows-1251")));
        get(client.writeVerified("Tank.name", S7Value.of(S7Type.STRING, "\u0434\u0430")));
        assertThat(cpu.tank(12).asNumbers()).contains(0xE4L, 0xE0L);
        assertThatThrownBy(() -> S7PlusClient.builder("x").textCharset(java.nio.charset.StandardCharsets.UTF_8))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static PlusLimits limits(Duration request, int subscriptions, Duration quiet) {
        PlusLimits d = PlusLimits.defaults();
        return new PlusLimits(request, d.browseTimeout(), d.connectTimeout(), d.answerOctets(), d.queuedRequests(),
                d.listedSymbols(), d.browseStep(), subscriptions, quiet);
    }
}

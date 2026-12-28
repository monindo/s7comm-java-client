package com.monindo.protocol.s7comm.client;

import static com.monindo.protocol.s7comm.client.S7ClientTest.failure;
import static com.monindo.protocol.s7comm.client.S7ClientTest.get;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.monindo.protocol.s7comm.BlockEntry;
import com.monindo.protocol.s7comm.BlockInfo;
import com.monindo.protocol.s7comm.BlockType;
import com.monindo.protocol.s7comm.CpuIdentity;
import com.monindo.protocol.s7comm.CpuState;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.Protection;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.SystemStatusList;
import com.monindo.protocol.s7comm.codec.Bcd;
import com.monindo.protocol.s7comm.codec.Blocks;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Reader;
import com.monindo.protocol.s7comm.codec.StatusLists;
import com.monindo.protocol.s7comm.codec.UserData;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.kb.Requirement;
import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class CpuServicesTest {

    private static final CpuIdentity ID = new CpuIdentity("6ES7 000-0AA00-0AA0", "3.2.7", "station", "cpu", "type", "S 1",
            "text");
    private static final LocalDateTime TIME = LocalDateTime.of(2026, 12, 23, 1, 2, 3, 4_000_000);
    private FakeCpu cpu;
    private S7Client client;
    private final List<DiagnosticEvent> events = new CopyOnWriteArrayList<>();

    @BeforeEach
    void start() throws IOException {
        cpu = new FakeCpu();
        client = cpu.client().diagnostics(events::add).limits(new ClientLimits(2, 10, Duration.ofSeconds(1),
                Duration.ofSeconds(1), 480, 5_000)).build();
    }

    @AfterEach
    void stop() throws IOException {
        client.close();
        cpu.close();
    }

    /** Answers status lists from a map; other lists are unknown. */
    private void lists(Map<Integer, SystemStatusList> lists) {
        cpu.services = q -> {
            UserData u = UserData.decode(q);
            if (u.sequence() == 0 && u.data().length() == 4) {
                asked = lists.get((int) u.data().unsigned(0, 2));
            }
            return asked == null ? List.of(u.refuse(0xD401).pdu(q.reference()))
                    : FakeCpu.userData(q, StatusLists.encode(asked), 50);
        };
    }

    private volatile SystemStatusList asked;

    @Test
    @Requirement({"REQ-SZL-001", "REQ-SZL-002", "REQ-SZL-003", "REQ-SZL-004", "REQ-SZL-005", "REQ-SZL-006", "REQ-SZL-007",
            "REQ-UD-003", "REQ-UD-005"})
    void statusLists() {
        SystemStatusList limits = new SystemStatusList(StatusLists.COMMUNICATION, 1, List.of(S7Data.of(new byte[40])));
        Protection p = new Protection(1, 0, 1, 1, 0);
        lists(Map.of(StatusLists.MODULE, StatusLists.module(ID), StatusLists.COMPONENT, StatusLists.component(ID),
                StatusLists.STATE, StatusLists.state(CpuState.RUN), StatusLists.COMMUNICATION, limits,
                StatusLists.PROTECTION_OLD, new SystemStatusList(StatusLists.PROTECTION_OLD, 4,
                        List.of(S7Data.ofHex("000400010000000100010000")))));
        assertThat(get(client.identity())).isEqualTo(ID);
        assertThat(get(client.cpuState())).isEqualTo(CpuState.RUN);
        assertThat(get(client.protection())).isEqualTo(p);
        assertThat(get(client.readStatusList(0x0131, 1))).isEqualTo(limits);
        assertThat(failure(client.readStatusList(0x9999, 0))).isInstanceOfSatisfying(S7ErrorException.class,
                e -> assertThat(e.error()).isEqualTo(0xD401));
        lists(Map.of(StatusLists.MODULE, StatusLists.module(ID)));
        assertThat(get(client.identity()).moduleName()).isEmpty();
        assertThatIllegalArgumentException().isThrownBy(() -> client.readStatusList(0x10000, 0));
        assertThatIllegalArgumentException().isThrownBy(() -> client.readStatusList(0, -1));
    }

    @Test
    @Requirement({"REQ-UD-003"})
    void theNextPartIsAskedInTheLongFormWhateverTheSequenceNumberIs() {
        SystemStatusList list = new SystemStatusList(0x0011, 0, List.of(S7Data.of(new byte[28]), S7Data.of(new byte[28])));
        S7Data all = StatusLists.encode(list);
        cpu.services = q -> {
            boolean first = q.parameters().length() == 8;
            S7Data part = first ? all.slice(0, 20) : all.slice(20, all.length() - 20);
            return List.of(UserData.decode(q).answer(0, part, first).pdu(q.reference()));
        };
        assertThat(get(client.readStatusList(0x0011, 0))).isEqualTo(list);
        assertThat(cpu.jobs).extracting(q -> q.parameters().hex()).containsExactly("0001120411440100",
                "000112081244010000000000");
        assertThat(cpu.jobs.get(1).data().hex()).isEqualTo("0a000000");
    }

    @Test
    @Requirement({"REQ-UD-004", "SEC-RES-001"})
    void anAnswerThatNeverEndsIsBounded() {
        cpu.services = q -> List.of(UserData.decode(q).answer(1, S7Data.of(new byte[400]), true).pdu(q.reference()));
        assertThat(failure(client.readStatusList(0x11, 0))).isInstanceOf(MalformedMessageException.class)
                .hasMessageContaining("answerOctets");
        assertThat(cpu.jobs).hasSize(13);
        cpu.services = q -> List.of(UserData.decode(q).answer(1, S7Data.empty(), true).pdu(q.reference()));
        assertThat(failure(client.readStatusList(0x11, 0))).isInstanceOf(MalformedMessageException.class);
        cpu.services = q -> List.of(new Pdu(Pdu.ACK, q.reference(), 0x8104, S7Data.empty(), S7Data.empty()));
        assertThat(failure(client.cpuState())).isInstanceOf(S7ErrorException.class);
    }

    @Test
    @Requirement({"REQ-CLK-001", "REQ-CLK-002", "REQ-CTL-003"})
    void clock() {
        List<S7Data> set = new CopyOnWriteArrayList<>();
        cpu.services = q -> {
            UserData u = UserData.decode(q);
            if (u.subfunction() == 2) {
                set.add(u.data());
                return List.of(u.answer(1, S7Data.empty(), false).pdu(q.reference()));
            }
            return List.of(u.answer(1, Bcd.clock(TIME), false).pdu(q.reference()));
        };
        assertThat(get(client.readClock())).isEqualTo(TIME);
        get(client.setClock(TIME));
        assertThat(set).containsExactly(Bcd.clock(TIME));
        assertThatIllegalArgumentException().isThrownBy(() -> client.setClock(TIME.withYear(1989)));
        assertThatIllegalArgumentException().isThrownBy(() -> client.setClock(TIME.withYear(2090)));
    }

    @Test
    @Requirement({"REQ-BLK-001", "REQ-BLK-002", "REQ-BLK-003", "REQ-BLK-004", "REQ-UD-003"})
    void blocks() {
        List<BlockEntry> all = IntStream.range(1, 300).mapToObj(i -> new BlockEntry(BlockType.DB, i, 1, 5)).toList();
        BlockInfo info = new BlockInfo(all.get(0), 100, 64, 0, false, TIME, TIME, "me", "", "n", "1.0", 1);
        cpu.services = q -> {
            UserData u = UserData.decode(q);
            if (u.subfunction() == Blocks.COUNT) {
                return FakeCpu.userData(q, Blocks.counts(Map.of(BlockType.DB, 299)), 400);
            }
            if (u.sequence() == 0 && u.data().unsigned(1, 1) != 'A' || u.data().length() == 8
                    && Blocks.infoRequest(u.data()).number() != 1) {
                return List.of(u.refuse(Blocks.NOT_FOUND).pdu(q.reference()));
            }
            return FakeCpu.userData(q, u.subfunction() == Blocks.LIST ? Blocks.list(all) : Blocks.info(info), 400);
        };
        assertThat(get(client.countBlocks())).containsEntry(BlockType.DB, 299);
        assertThat(get(client.listBlocks(BlockType.DB))).isEqualTo(all);
        assertThat(get(client.listBlocks(BlockType.FC))).isEmpty();
        assertThat(get(client.blockInfo(BlockType.DB, 1))).isEqualTo(info);
        assertThat(failure(client.blockInfo(BlockType.DB, 2))).isInstanceOf(S7ErrorException.class);
        assertThatIllegalArgumentException().isThrownBy(() -> client.blockInfo(BlockType.DB, 65_536));
        cpu.services = q -> List.of(UserData.decode(q).refuse(0x8500).pdu(q.reference()));
        assertThat(failure(client.listBlocks(BlockType.DB))).isInstanceOf(S7ErrorException.class);
    }

    @Test
    @Requirement({"REQ-UPL-001", "REQ-UPL-002"})
    void uploadAlwaysEnds() {
        S7Data block = S7Data.of(new byte[1_000]);
        cpu.services = q -> List.of(switch (q.function()) {
            case Pdu.START_UPLOAD -> q.answer(0, S7Data.ofHex("1d000100000000070730303031303030"), S7Data.empty());
            case Pdu.UPLOAD -> {
                long part = cpu.jobs.stream().filter(j -> j.function() == Pdu.UPLOAD).count();
                yield q.answer(0, S7Data.ofHex(part < 5 ? "1e01" : "1e00"),
                        new Writer().u16(200).u16(0xFB).octets(block.slice(0, 200)).data());
            }
            default -> q.answer(0, S7Data.ofHex("1f"), S7Data.empty());
        });
        assertThat(get(client.uploadBlock(BlockType.DB, 1))).isEqualTo(block);
        assertThat(cpu.jobs).extracting(Pdu::function).startsWith(Pdu.START_UPLOAD, Pdu.UPLOAD)
                .endsWith(Pdu.UPLOAD, Pdu.END_UPLOAD);
        assertThat(cpu.jobs.subList(1, cpu.jobs.size())).allMatch(j -> new Reader(j.parameters().slice(4, 4)).u32() == 7);
        // A block without an end, then a failure in the middle.
        var good = cpu.services;
        for (Pdu bad : List.of(Pdu.job(S7Data.ofHex("1e01"), new Writer().u16(400).u16(0xFB).zeros(400).data()))) {
            cpu.jobs.clear();
            cpu.services = q -> q.function() == Pdu.UPLOAD ? List.of(q.answer(0, bad.parameters(), bad.data()))
                    : good.apply(q);
            assertThat(failure(client.uploadBlock(BlockType.DB, 1))).isInstanceOf(MalformedMessageException.class);
            assertThat(cpu.jobs.get(cpu.jobs.size() - 1).function()).isEqualTo(Pdu.END_UPLOAD);
        }
        cpu.services = q -> q.function() == Pdu.UPLOAD ? List.of(q.answer(0xD204, S7Data.empty(), S7Data.empty()))
                : good.apply(q);
        assertThat(failure(client.uploadBlock(BlockType.DB, 1))).isInstanceOf(S7ErrorException.class);
        assertThat(cpu.jobs.get(cpu.jobs.size() - 1).function()).isEqualTo(Pdu.END_UPLOAD);
    }

    @Test
    @Requirement({"REQ-CTL-001", "REQ-CTL-002", "REQ-CTL-003"})
    void control() {
        List<String> sent = new ArrayList<>();
        cpu.services = q -> {
            sent.add(q.parameters().hex());
            return List.of(q.answer(0, q.parameters().slice(0, 1), S7Data.empty()));
        };
        get(client.stop());
        get(client.warmRestart());
        get(client.coldRestart());
        assertThat(sent).containsExactly("29000000000009505f50524f4752414d",
                "28000000000000fd000009505f50524f4752414d", "28000000000000fd0002432009505f50524f4752414d");
        cpu.services = q -> List.of(q.answer(0x8302, S7Data.empty(), S7Data.empty()));
        assertThat(failure(client.stop())).isInstanceOf(S7ErrorException.class).hasMessageContaining("the stop");
    }

    @Test
    @Requirement({"REQ-PWD-001", "REQ-PWD-002", "SEC-SECRET-001"})
    void password() {
        List<S7Data> sent = new CopyOnWriteArrayList<>();
        cpu.services = q -> {
            UserData u = UserData.decode(q);
            sent.add(u.data());
            return List.of((sent.size() == 1 ? u.refuse(0xD602) : u.answer(1, S7Data.empty(), false)).pdu(q.reference()));
        };
        Throwable refused = failure(client.authenticate("secret".toCharArray()));
        assertThat(refused).isInstanceOf(S7ErrorException.class);
        assertThat(refused.toString()).doesNotContain("secret").doesNotContain(sent.get(0).hex());
        get(client.authenticate("secret".toCharArray()));
        get(client.endAuthentication());
        assertThat(sent.get(2).length()).isZero();
        assertThat(events.toString()).doesNotContain("secret").doesNotContain(sent.get(0).hex());
        assertThatIllegalArgumentException().isThrownBy(() -> client.authenticate(new char[0]));
    }
}

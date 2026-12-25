package com.monindo.protocol.s7comm.client.docs.examples;

import static org.assertj.core.api.Assertions.assertThat;

import com.monindo.protocol.s7comm.BlockEntry;
import com.monindo.protocol.s7comm.BlockType;
import com.monindo.protocol.s7comm.ConnectionRefusedException;
import com.monindo.protocol.s7comm.CpuIdentity;
import com.monindo.protocol.s7comm.CpuState;
import com.monindo.protocol.s7comm.DeviceProfile;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Area;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.SessionSecurity;
import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.client.AddressResolver;
import com.monindo.protocol.s7comm.client.ClientThreads;
import com.monindo.protocol.s7comm.client.ConnectionInfo;
import com.monindo.protocol.s7comm.client.FakeCpu;
import com.monindo.protocol.s7comm.client.FakePlusCpu;
import com.monindo.protocol.s7comm.client.ReadPlan;
import com.monindo.protocol.s7comm.client.ReadResult;
import com.monindo.protocol.s7comm.client.S7Client;
import com.monindo.protocol.s7comm.client.Subscription;
import com.monindo.protocol.s7comm.client.Watch;
import com.monindo.protocol.s7comm.client.WatchListener;
import com.monindo.protocol.s7comm.client.WriteRequest;
import com.monindo.protocol.s7comm.client.WriteResult;
import com.monindo.protocol.s7comm.client.plus.CpuCertificate;
import com.monindo.protocol.s7comm.client.plus.DataBlock;
import com.monindo.protocol.s7comm.client.plus.S7PlusClient;
import com.monindo.protocol.s7comm.client.plus.Symbol;
import com.monindo.protocol.s7comm.client.plus.SymbolListener;
import com.monindo.protocol.s7comm.client.plus.SymbolNode;
import com.monindo.protocol.s7comm.client.plus.SymbolPlan;
import com.monindo.protocol.s7comm.client.plus.SymbolResult;
import com.monindo.protocol.s7comm.client.plus.SymbolSubscription;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.Test;

/** The code of README.md and of docs/. The methods that name a real address or change a CPU compile only. */
class DocsExample {

    void readme() {
        try (S7Client client = S7Client.builder("192.0.2.10").rackSlot(0, 1).build()) {
            S7Value speed = client.read("DB1.DBD4:REAL").toCompletableFuture().join();
            System.out.println("speed = " + speed.asDouble());
        }
    }

    void settings() {
        S7Client s7300 = S7Client.builder("192.0.2.10").profile(DeviceProfile.S7_300).build();
        S7Client logo = S7Client.builder("192.0.2.11")
                .tsaps(Tsap.parse("03.00"), Tsap.parse("02.00"))
                .build();
        ConnectionInfo info = s7300.connect().toCompletableFuture().join();
        System.out.println(info.pduLength() + " octets, " + info.parallelJobs() + " jobs");
        S7Client checked = S7Client.builder("192.0.2.10")
                .diagnostics(event -> System.out.println(event.type() + " " + event.detail()))
                .build();
        System.out.println(checked.statistics() + " " + logo.statistics());
    }

    private static void tutorial(S7Client client) {
        S7Value word = client.read("DB1.DBW8:INT").toCompletableFuture().join();
        System.out.println("DB1.DBW8 = " + word.asLong());
        client.write("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
        try {
            client.read("DB99.DBW0:INT").toCompletableFuture().join();
        } catch (CompletionException e) {
            System.out.println(e.getCause().getMessage());
        }
    }

    private static List<WriteResult> several(S7Client client) {
        List<ReadResult> results = client.readAll(List.of(
                S7Address.parse("DB1.DBD4:REAL"),
                S7Address.parse("DB1.DBX12.0"),
                S7Address.parse("MW20"))).toCompletableFuture().join();
        for (ReadResult r : results) {
            System.out.println(r.address() + ": " + (r.isSuccess() ? r.value() : r.failure().get().getMessage()));
        }
        List<WriteResult> written = client.writeAll(List.of(
                WriteRequest.of("DB1.DBW8:INT", S7Value.int16(1_500)),
                WriteRequest.of("DB1.DBX12.0", S7Value.bool(true)))).toCompletableFuture().join();
        for (WriteResult w : written) {
            System.out.println(w.address() + ": " + (w.isSuccess() ? "written" : w.failure().get().getMessage()));
        }
        S7Data octets = client.readOctets(S7Area.DATA_BLOCK, 1, 0, 30).toCompletableFuture().join();
        System.out.println(octets.hex());
        S7Value table = client.read("DB1.DBW14:INT[3]").toCompletableFuture().join();
        System.out.println(table.elements());
        client.write("DB1.DBW14:INT[3]", S7Value.of(S7Type.INT, 1, 2, 3)).toCompletableFuture().join();
        return written;
    }

    private static void failures(S7Client client) {
        client.read("DB1.DBW8:INT").whenComplete((value, failure) -> {
            Throwable cause = failure instanceof CompletionException ? failure.getCause() : failure;
            switch (cause) {
                case null -> System.out.println(value.asLong());
                case S7ItemException e -> System.out.println("the CPU refused the address: " + e.returnCode());
                case S7ErrorException e -> System.out.println("the CPU refused the job: " + e.getMessage());
                case ConnectionRefusedException e -> System.out.println("wrong rack, slot or TSAP: " + e.getMessage());
                case S7TimeoutException e -> System.out.println("no answer in time");
                case S7Exception e -> System.out.println("connection or protocol: " + e.getMessage());
                default -> System.out.println("a mistake in this program: " + cause);
            }
        }).exceptionally(e -> null).toCompletableFuture().join();
    }

    private static Watch changes(S7Client client) {
        WatchListener listener = new WatchListener() {
            @Override
            public void changed(ReadResult result) {
                System.out.println(result.address() + " " + (result.isSuccess() ? result.value() : result.failure()));
            }

            @Override
            public void failed(S7Exception failure) {
                System.out.println("the values are stale: " + failure.getMessage());
            }
        };
        Watch watch = client.watch(List.of(S7Address.parse("DB1.DBD4:REAL"), S7Address.parse("M10.2")),
                Duration.ofSeconds(1), listener);
        return watch;
    }

    void subscribe(S7Client client, WatchListener listener) {
        CompletionStage<Subscription> subscription = client.subscribe(
                List.of(S7Address.parse("DB1.DBD4:REAL")), Duration.ofSeconds(1), listener);
        subscription.toCompletableFuture().join().close();
    }

    void reports() {
        S7Client client = S7Client.builder("192.0.2.10")
                .anomalyReports(true)
                .build();
        client.close();
    }

    void cpu(S7Client client) {
        CpuIdentity identity = client.identity().toCompletableFuture().join();
        System.out.println(identity.orderNumber() + " " + identity.firmware());
        CpuState state = client.cpuState().toCompletableFuture().join();
        LocalDateTime clock = client.readClock().toCompletableFuture().join();
        System.out.println(state + " " + clock);
        for (BlockEntry block : client.listBlocks(BlockType.DB).toCompletableFuture().join()) {
            System.out.println("DB" + block.number());
        }
    }

    void changeTheCpu(S7Client client) {
        client.setClock(LocalDateTime.now()).toCompletableFuture().join();
        client.stop().toCompletableFuture().join();
        client.warmRestart().toCompletableFuture().join();
    }

    void password(S7Client client, char[] password) {
        client.authenticate(password).toCompletableFuture().join();
        Arrays.fill(password, ' ');
        client.endAuthentication().toCompletableFuture().join();
    }

    void byName(String sha256) {
        try (S7PlusClient client = S7PlusClient.builder("192.0.2.10").trustCertificate(sha256).build()) {
            S7Value level = client.read("Tank.level").toCompletableFuture().join();
            System.out.println("level = " + level.asDouble());
        }
    }

    void names(S7PlusClient client) {
        for (DataBlock block : client.dataBlocks().toCompletableFuture().join()) {
            System.out.println("DB" + block.number() + " " + block.name());
        }
        for (Symbol symbol : client.symbols("Tank").toCompletableFuture().join()) {
            System.out.println(symbol.name() + " : " + symbol.typeText());
        }
        List<SymbolResult> results = client.readAll(List.of("Tank.level", "Tank.count")).toCompletableFuture().join();
        for (SymbolResult result : results) {
            System.out.println(result.name() + " " + (result.isSuccess() ? result.value() : result.failure()));
        }
        client.write("Tank.count", S7Value.int16(1_500)).toCompletableFuture().join();
    }

    void certificate() {
        try (S7PlusClient client = S7PlusClient.builder("192.0.2.10").build()) {
            CpuCertificate seen = client.readCertificate().toCompletableFuture().join();
            System.out.println(seen.sha256() + ", valid until " + seen.notAfter());
        }
    }

    S7Value program(S7PlusClient client) {
        for (SymbolNode node : client.browse("Tank", 0).toCompletableFuture().join().nodes()) {
            System.out.println(node.name() + " " + node.kind() + " " + node.typeText());
        }
        SymbolPlan plan = SymbolPlan.of(client.symbols("Tank").toCompletableFuture().join());
        List<SymbolResult> cycle = client.read(plan).toCompletableFuture().join();
        assertThat(cycle).first().matches(SymbolResult::isSuccess);
        S7Value read = client.writeVerified("Tank.count", S7Value.int16(1_500)).toCompletableFuture().join();
        return read;
    }

    void unchecked(String sha256) {
        S7PlusClient client = S7PlusClient.builder("192.0.2.10")
                .trustCertificate(sha256)
                .allowUncheckedWrites(true)
                .build();
        client.close();
    }

    void anotherProgram(String sha256) {
        S7PlusClient client = S7PlusClient.builder("192.0.2.10")
                .trustCertificate(sha256)
                .onProgramChange(change -> System.out.println("another program since " + change.time()))
                .build();
        client.close();
    }

    void older() {
        S7PlusClient client = S7PlusClient.builder("192.0.2.12")
                .weakestSecurity(SessionSecurity.SESSION_KEY)
                .build();
        client.close();
    }

    void changes(S7PlusClient client, SymbolListener listener) {
        CompletionStage<SymbolSubscription> subscription = client.subscribe(
                List.of("Tank.level", "Tank.count"), Duration.ofMillis(500), listener);
        subscription.toCompletableFuture().join().close();
    }

    void protectedCpu(String sha256, char[] password) {
        S7PlusClient client = S7PlusClient.builder("192.0.2.10")
                .trustCertificate(sha256)
                .password(password)
                .build();
        client.close();
    }

    @Test
    void theExamplesByNameRun() throws Exception {
        try (FakePlusCpu cpu = new FakePlusCpu(); S7PlusClient client = cpu.client().build()) {
            names(client);
            assertThat(client.read("Tank.count").toCompletableFuture().join().asLong()).isEqualTo(1_500);
            changes(client, result -> { });
            assertThat(program(client).asLong()).isEqualTo(1_500);
        }
    }

    void connection() {
        AddressResolver devicesOnly = host -> {
            InetAddress address = InetAddress.getByName(host);
            if (!address.isSiteLocalAddress()) {
                throw new IOException(host + " is outside the network of the devices");
            }
            return address;
        };
        S7Client press = S7Client.builder("press-1.example")
                .profile(DeviceProfile.S7_1500)
                .addressResolver(devicesOnly)
                .reconnectDelay(Duration.ofSeconds(1), Duration.ofMinutes(1))
                .onModeTransition(e -> System.out.println("the CPU is in " + e.state()))
                .build();
        press.close();
        try (ClientThreads threads = ClientThreads.create()) {
            List<S7Client> clients = new ArrayList<>();
            for (String host : List.of("192.0.2.10", "192.0.2.11")) {
                clients.add(S7Client.builder(host).threads(threads).build());
            }
            System.out.println(clients.size() + " clients");
        }
    }

    void readAgain(S7Client client) {
        ReadPlan plan = ReadPlan.of(List.of(
                S7Address.parse("DB1.DBD4:REAL"),
                S7Address.parse("DB1.DBW8:INT"),
                S7Address.parse("DB1.DBX12.0")));
        for (ReadResult r : client.read(plan).toCompletableFuture().join()) {
            System.out.println(r.time() + " " + r.address() + ": " + (r.isSuccess() ? r.value() : "no value"));
        }
    }

    void writeAndCheck(S7Client client) {
        S7Value held = client.writeVerified("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
        System.out.println("the CPU holds " + held.asLong());
    }

    void exactNumbers(S7Client client) {
        S7Address speed = S7Address.parse("DB1.DBD4:REAL");
        BigDecimal number = client.read(speed).toCompletableFuture().join().asDecimal();
        client.write(speed, S7Value.of(speed, number.add(BigDecimal.ONE))).toCompletableFuture().join();
    }

    void decideWithoutTheMessage(S7Client client) {
        S7Exception reason = client.writeAll(List.of(WriteRequest.of("DB1.DBW8:INT", S7Value.int16(1_500))))
                .toCompletableFuture().join().get(0).failure().orElse(null);
        if (reason != null) {
            System.out.println(reason.delivery() + ", " + reason.failureClass() + ", " + reason.hints());
        }
    }

    @Test
    void theExamplesRun() throws Exception {
        try (FakeCpu cpu = new FakeCpu(); S7Client client = cpu.client().build()) {
            tutorial(client);
            assertThat(client.read("DB1.DBW8:INT").toCompletableFuture().join().asLong()).isEqualTo(1_500);
            assertThat(several(client)).allMatch(WriteResult::isSuccess);
            failures(client);
            changes(client).close();
        }
    }
}

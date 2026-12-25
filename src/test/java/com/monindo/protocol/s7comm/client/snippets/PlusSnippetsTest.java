package com.monindo.protocol.s7comm.client.snippets;

import static org.assertj.core.api.Assertions.assertThat;

import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.client.FakePlusCpu;
import com.monindo.protocol.s7comm.client.plus.BrowsePage;
import com.monindo.protocol.s7comm.client.plus.CpuCertificate;
import com.monindo.protocol.s7comm.client.plus.PlusLimits;
import com.monindo.protocol.s7comm.client.plus.S7PlusClient;
import com.monindo.protocol.s7comm.client.plus.SessionInfo;
import com.monindo.protocol.s7comm.client.plus.SymbolName;
import com.monindo.protocol.s7comm.client.plus.SymbolNode;
import com.monindo.protocol.s7comm.client.plus.SymbolPlan;
import com.monindo.protocol.s7comm.client.plus.SymbolResult;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The code examples of the Javadoc of S7comm-plus. */
class PlusSnippetsTest {

    private FakePlusCpu cpu;

    @BeforeEach
    void start() throws Exception {
        cpu = new FakePlusCpu();
    }

    @AfterEach
    void stop() throws Exception {
        cpu.close();
    }

    private S7PlusClient.Builder plusClient(String host) {
        assertThat(host).isEqualTo("192.0.2.10");
        return cpu.client();
    }

    @Test
    void first() {
        String sha256 = FakePlusCpu.pin();
        // @start region=first
        // @replace substring="plusClient" replacement="S7PlusClient.builder" :
        try (S7PlusClient client = plusClient("192.0.2.10").trustCertificate(sha256).build()) {
            S7Value level = client.read("Tank.level").toCompletableFuture().join();
            client.write("Tank.count", S7Value.int16(1_500)).toCompletableFuture().join();
            use(level.asDouble());
        }
        // @end
        try (S7PlusClient client = cpu.client().build()) {
            assertThat(client.read("Tank.count").toCompletableFuture().join().asLong()).isEqualTo(1_500);
        }
    }

    private static void use(double value) {
        assertThat(value).isEqualTo(12.5);
    }

    @Test
    void configure() {
        cpu.protection = 3;
        char[] password = FakePlusCpu.PASSWORD.toCharArray();
        String sha256 = FakePlusCpu.pin();
        PlusLimits limits = new PlusLimits(Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(5), 1 << 20,
                256, 100_000, 1_000, 4, Duration.ofSeconds(10));
        // @start region=configure
        // @replace substring="plusClient" replacement="S7PlusClient.builder" :
        S7PlusClient client = plusClient("192.0.2.10")
                .trustCertificate(sha256)
                .password(password)
                .limits(limits)
                .build();
        Arrays.fill(password, ' '); // the client has its own copy
        // @end
        assertThat(client.connect().toCompletableFuture().join().access()).isEqualTo(SessionInfo.Access.FULL);
        client.close();
    }

    @Test
    void plan() {
        try (S7PlusClient client = cpu.client().build()) {
            // @start region=plan
            SymbolPlan plan = SymbolPlan.of(client.symbols("Tank").toCompletableFuture().join());
            for (SymbolResult r : client.read(plan).toCompletableFuture().join()) {
                show(r.name(), r.isSuccess() ? r.value() : r.failure().orElseThrow());
            }
            // @end
        }
        assertThat(shown).contains("Tank.level").hasSize(6);
    }

    private final List<String> shown = new ArrayList<>();

    private void show(String name, Object what) {
        assertThat(what).isNotNull();
        shown.add(name);
    }

    @Test
    void names() {
        // @start region=names
        String name = SymbolName.of(List.of("Line 1", "speed.max")); // "Line 1"."speed.max"
        List<String> parts = SymbolName.parse("Line 1.motor[2].speed"); // "Line 1", motor[2], speed
        // @end
        assertThat(name).isEqualTo("\"Line 1\".\"speed.max\"");
        assertThat(parts).containsExactly("\"Line 1\"", "motor[2]", "speed");
    }

    @Test
    void certificate() {
        try (S7PlusClient client = S7PlusClient.builder("127.0.0.1").port(cpu.port()).build()) {
            // @start region=certificate
            CpuCertificate seen = client.readCertificate().toCompletableFuture().join();
            show(seen.sha256(), seen.notAfter()); // a person compares it with the one of the CPU
            // @end
            assertThat(shown).containsExactly(FakePlusCpu.pin());
        }
    }

    @Test
    void browse() {
        try (S7PlusClient client = cpu.client().build()) {
            // @start region=browse
            for (SymbolNode node : client.browse().toCompletableFuture().join().nodes()) {
                if (node.kind().hasEntries()) {
                    BrowsePage inside = client.browse(node.name(), 0).toCompletableFuture().join();
                    show(node.name(), inside.nodes());
                }
            }
            // @end
        }
        assertThat(shown).containsExactly("Tank", "\"Line 1\"");
    }

    @Test
    void writeVerified() {
        try (S7PlusClient client = cpu.client().build()) {
            // @start region=write-verified
            S7Value read = client.writeVerified("Tank.count", S7Value.int16(1_500)).toCompletableFuture().join();
            // @end
            assertThat(read.asLong()).isEqualTo(1_500);
        }
    }
}

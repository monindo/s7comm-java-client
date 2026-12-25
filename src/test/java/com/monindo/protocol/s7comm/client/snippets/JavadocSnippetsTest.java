package com.monindo.protocol.s7comm.client.snippets;

import static org.assertj.core.api.Assertions.assertThat;

import com.monindo.protocol.s7comm.ConnectionType;
import com.monindo.protocol.s7comm.DeviceProfile;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.Tsap;
import com.monindo.protocol.s7comm.client.AddressResolver;
import com.monindo.protocol.s7comm.client.ClientLimits;
import com.monindo.protocol.s7comm.client.ClientThreads;
import com.monindo.protocol.s7comm.client.FakeCpu;
import com.monindo.protocol.s7comm.client.ReadPlan;
import com.monindo.protocol.s7comm.client.ReadResult;
import com.monindo.protocol.s7comm.client.S7Client;
import com.monindo.protocol.s7comm.client.Subscription;
import com.monindo.protocol.s7comm.client.Watch;
import com.monindo.protocol.s7comm.client.WriteRequest;
import com.monindo.protocol.s7comm.client.WriteResult;
import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The code examples of the Javadoc. */
class JavadocSnippetsTest {

    private FakeCpu cpu;

    @BeforeEach
    void start() throws Exception {
        cpu = new FakeCpu();
    }

    @AfterEach
    void stop() throws Exception {
        cpu.close();
    }

    private S7Client.Builder s7Client(String host) {
        assertThat(host).isEqualTo("192.0.2.10");
        return cpu.client();
    }

    @Test
    void quickStart() {
        quick();
        assertThat(cpu.memory.get(1)[8] << 8 | cpu.memory.get(1)[9] & 0xFF).isEqualTo(1_500);
    }

    private void quick() {
        // @start region=quick-start
        // @replace substring="s7Client" replacement="S7Client.builder" :
        try (S7Client client = s7Client("192.0.2.10").rackSlot(0, 1).build()) {
            S7Value speed = client.read("DB1.DBD4:REAL").toCompletableFuture().join();
            client.write("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
            use(speed.asDouble());
        }
        // @end
    }

    private static void use(double value) {
        assertThat(value).isZero();
    }

    @Test
    void configure() {
        // @start region=configure
        // @replace substring="s7Client" replacement="S7Client.builder" :
        S7Client client = s7Client("192.0.2.10")
                .rackSlot(0, 2)
                .connectionType(ConnectionType.OP)
                .retryReads(true)
                .build();
        // @end
        client.close();
        // @start region=tsaps
        // @replace substring="s7Client" replacement="S7Client.builder" :
        S7Client logo = s7Client("192.0.2.10")
                .tsaps(Tsap.parse("03.00"), Tsap.parse("02.00"))
                .build();
        // @end
        logo.close();
        // @start region=profile
        // @replace substring="s7Client" replacement="S7Client.builder" :
        S7Client s7300 = s7Client("192.0.2.10").profile(DeviceProfile.S7_300).build();
        // @end
        s7300.close();
        // @start region=limits
        ClientLimits d = ClientLimits.defaults();
        ClientLimits patient = new ClientLimits(d.parallelJobs(), d.queuedJobs(), Duration.ofSeconds(10),
                d.connectTimeout(), d.pduLength(), d.answerOctets());
        // @end
        assertThat(patient.requestTimeout()).hasSeconds(10);
    }

    @Test
    void connection() throws Exception {
        // @start region=address-resolver
        AddressResolver devicesOnly = host -> {
            InetAddress address = InetAddress.getByName(host);
            if (!address.isSiteLocalAddress()) {
                throw new IOException(host + " is outside the network of the devices");
            }
            return address;
        };
        // @end
        assertThat(devicesOnly.resolve("192.168.0.1").isSiteLocalAddress()).isTrue();
        // @start region=mode-transition
        // @replace substring="s7Client" replacement="S7Client.builder" :
        S7Client.Builder builder = s7Client("192.0.2.10")
                .onModeTransition(e -> System.out.println("the CPU is in " + e.state() + " since " + e.time()));
        // @end
        builder.build().close();
        // @start region=client-threads
        try (ClientThreads threads = ClientThreads.create()) {
            List<S7Client> clients = new ArrayList<>();
            for (String host : List.of("192.0.2.10", "192.0.2.11")) {
                clients.add(S7Client.builder(host).threads(threads).build());
            }
            // Use the clients.
        }
        // @end
        try (S7Client client = cpu.client().build()) {
            // @start region=await
            try {
                System.out.println(S7Client.await(client.read("DB1.DBW8:INT")).asLong());
            } catch (S7Exception e) {
                System.err.println(e.getMessage() + " " + e.hints());
            }
            // @end
        }
    }

    @Test
    void readAndWrite() throws Exception {
        try (S7Client client = cpu.client().build()) {
            // @start region=read
            S7Value names = client.read("DB1.DBB10:STRING[20]").toCompletableFuture().join();
            // @end
            assertThat(names.asText()).isEmpty();
            // @start region=read-all
            List<S7Address> addresses = List.of(S7Address.parse("DB1.DBD4:REAL"), S7Address.parse("M10.2"));
            for (ReadResult r : client.readAll(addresses).toCompletableFuture().join()) {
                if (r.isSuccess()) {
                    System.out.println(r.address() + " = " + r.value().elements());
                }
            }
            // @end
            // @start region=write
            try {
                client.write("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
            } catch (CompletionException e) {
                if (e.getCause() instanceof S7ItemException refused) {
                    System.err.println("the CPU refused the write: " + refused.returnCode());
                }
            }
            // @end
            // @start region=read-plan
            ReadPlan plan = ReadPlan.of(List.of(S7Address.parse("DB1.DBD4:REAL"), S7Address.parse("DB1.DBW8:INT"),
                    S7Address.parse("DB1.DBX12.0")));
            // For each cycle:
            for (ReadResult r : client.read(plan).toCompletableFuture().join()) {
                System.out.println(r.address() + " at " + r.time());
            }
            // @end
            // @start region=write-verified
            S7Value held = client.writeVerified("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
            System.out.println("the CPU holds " + held.asLong());
            // @end
            // @start region=write-all
            List<WriteResult> results = client.writeAll(List.of(
                    WriteRequest.of("DB1.DBW8:INT", S7Value.int16(1_500)),
                    WriteRequest.of("DB1.DBW10:INT[2]", S7Value.of(S7Type.INT, 1, 2)))).toCompletableFuture().join();
            // @end
            assertThat(results).allMatch(WriteResult::isSuccess);
            CountDownLatch seen = new CountDownLatch(2);
            // @start region=watch
            Watch watch = client.watch(addresses, Duration.ofMillis(500), changed -> {
                System.out.println(changed.address() + " changed");
                seen.countDown(); // @replace regex=".*" replacement=""
            });
            // Later:
            // watch.close();
            // @end
            assertThat(seen.await(5, TimeUnit.SECONDS)).isTrue();
            watch.close();
            CompletionException refused = org.assertj.core.api.Assertions.catchThrowableOfType(CompletionException.class,
                    () -> subscribe(client));
            assertThat(refused).hasCauseInstanceOf(com.monindo.protocol.s7comm.S7ErrorException.class);
        }
    }

    private static void subscribe(S7Client client) {
        // @start region=subscribe
        List<S7Address> levels = List.of(S7Address.parse("DB1.DBD4:REAL"), S7Address.parse("DB1.DBX0.3"));
        Subscription subscription = client.subscribe(levels, Duration.ofMillis(500),
                changed -> System.out.println(changed.address() + " changed")).toCompletableFuture().join();
        // Later:
        subscription.close();
        // @end
    }
}

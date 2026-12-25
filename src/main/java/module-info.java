/**
 * The S7comm client: it reads and writes the variables of a SIMATIC S7 CPU, and reads its identity, state, clock and
 * blocks.
 *
 * <h2>Start here</h2>
 * {@link com.monindo.protocol.s7comm.client.S7Client} is the entry point. One client talks to one CPU. This example
 * reads a variable and writes another one:
 * {@snippet id=quick-start :
 * // @replace substring="s7Client" replacement="S7Client.builder" :
 * try (S7Client client = s7Client("192.0.2.10").rackSlot(0, 1).build()) {
 *     S7Value speed = client.read("DB1.DBD4:REAL").toCompletableFuture().join();
 *     client.write("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
 *     use(speed.asDouble());
 * }
 * }
 *
 * <p>This module requires {@code com.monindo.protocol.s7comm.common} transitively. That module holds the addresses, the
 * values, the exceptions and the diagnostics that the client uses.
 *
 * <h2>What the client does and does not do</h2>
 * <ul>
 * <li>It changes a CPU only when the application calls a method that writes, sets the clock, starts or stops. The
 *     Javadoc of each such method says so.</li>
 * <li>It never sends such a request again by itself.</li>
 * <li>It opens no socket before the first request.</li>
 * <li>It checks every length and count that a CPU sends before it uses it. The bounds are in
 *     {@link com.monindo.protocol.s7comm.client.ClientLimits}.</li>
 * <li>It sends nothing to anyone but the CPU that the application names.</li>
 * </ul>
 *
 * <p>S7comm does not authenticate CPUs or messages. Use the client on a network that only trusted devices can reach.
 */
module com.monindo.protocol.s7comm.client {
    requires transitive com.monindo.protocol.s7comm.common;

    exports com.monindo.protocol.s7comm.client;
    exports com.monindo.protocol.s7comm.client.plus;
}

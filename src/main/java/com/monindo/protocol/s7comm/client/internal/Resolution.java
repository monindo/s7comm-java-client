package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.client.AddressResolver;
import java.io.IOException;
import java.net.InetAddress;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;

/** Asks for the address of a CPU away from the loop thread, because it can take long. */
final class Resolution {

    private Resolution() {
    }

    /**
     * Asks the resolver on a virtual thread.
     *
     * @param resolver the resolver of the application
     * @param host     the name or address of the CPU
     * @param core     its loop thread gets the result, unless it is closed
     * @param result   the address, or why there is none
     */
    static void start(AddressResolver resolver, String host, Core core, BiConsumer<InetAddress, Throwable> result) {
        CompletableFuture.supplyAsync(() -> {
            try {
                return Objects.requireNonNull(resolver.resolve(host), "it gives no address");
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, task -> Thread.ofVirtual().name("s7comm-client-resolver").start(task)).whenComplete((address, failure) -> {
            try {
                core.loop().execute(() -> result.accept(address, failure == null ? null : Core.cause(failure)));
            } catch (RejectedExecutionException e) {
                core.diagnostics().count(DiagnosticEvent.Type.NETWORK_ERROR);
            }
        });
    }
}

package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.diagnostics.DiagnosticEvent;
import com.monindo.protocol.s7comm.support.AnomalyReports;
import com.monindo.protocol.s7comm.support.Diagnostics;
import com.monindo.protocol.s7comm.transport.EventLoop;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

/**
 * What the parts of one client share.
 *
 * @param loop        the event loop of the client
 * @param diagnostics the diagnostics of the client
 * @param callbacks   the executor that completes the stages of the application
 * @param reports     the anomaly reports, or {@code null} when they are off
 */
public record Core(EventLoop loop, Diagnostics diagnostics, Executor callbacks, AnomalyReports reports) {

    /**
     * Gives an internal result to the application, on the callback executor.
     *
     * @param <T>    the type of the result
     * @param result a stage that completes on the loop thread
     * @return the stage for the application
     */
    public <T> CompletionStage<T> deliver(CompletionStage<T> result) {
        CompletableFuture<T> f = new CompletableFuture<>();
        result.whenComplete((value, failure) -> {
            Runnable completion = failure == null ? () -> f.complete(value)
                    : () -> f.completeExceptionally(cause(failure));
            try {
                callbacks.execute(completion);
            } catch (RejectedExecutionException e) {
                completion.run();
            }
        });
        return f;
    }

    /**
     * The failure without the wrapper that the stages of the JDK add.
     *
     * @param failure the failure
     * @return the first cause that is not a {@link CompletionException}
     */
    public static Throwable cause(Throwable failure) {
        Throwable t = failure;
        while (t instanceof CompletionException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    /**
     * Runs code of the application here. Its exceptions are reported and go no further.
     *
     * @param call the code
     */
    public void guard(Runnable call) {
        try {
            call.run();
        } catch (RuntimeException e) {
            diagnostics.emit(DiagnosticEvent.Type.HANDLER_ERROR, "", "callback failed: " + e);
        }
    }
}

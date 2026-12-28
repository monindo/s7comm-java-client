package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.client.internal.Core;
import com.monindo.protocol.s7comm.client.internal.RangePlan;
import com.monindo.protocol.s7comm.client.internal.Session;
import com.monindo.protocol.s7comm.client.internal.VariableService;
import com.monindo.protocol.s7comm.codec.Cyclic;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Range;
import com.monindo.protocol.s7comm.codec.UserData;
import java.nio.charset.Charset;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

/**
 * Variables that the CPU sends when they change. {@link S7Client#subscribe S7Client.subscribe} makes it. After a lost
 * connection it subscribes again, until you close it or the client.
 */
public final class Subscription implements AutoCloseable {

    /** The shortest time between a lost connection and the next attempt. */
    private static final Duration RETRY = Duration.ofSeconds(1);
    private static final String WHAT = "the subscription";

    private final Core core;
    private final Session session;
    private final VariableService variables;
    private final Charset charset;
    private final List<S7Address> addresses;
    private final WatchListener listener;
    private final RangePlan plan;
    private final Cyclic request;
    private final Session.Subscriber subscriber = new Receiver();
    /** The last result of each range. Loop thread only. */
    private List<Range.Value> values;
    /** The last results, or null when the next ones all count as new. Loop thread only. */
    private List<ReadResult> last;
    private int id;
    private volatile boolean closed;

    Subscription(Core core, Session session, VariableService variables, Charset charset, List<S7Address> addresses, Duration interval, WatchListener listener) {
        if (addresses.isEmpty() || !addresses.stream().allMatch(RangePlan::covers)) {
            throw new IllegalArgumentException("a subscription needs addresses in the first 65536 octets of data blocks;"
                    + " use watch for others");
        }
        this.core = core;
        this.session = session;
        this.variables = variables;
        this.charset = charset;
        this.addresses = addresses;
        this.listener = listener;
        this.plan = new RangePlan(addresses);
        if (plan.ranges().size() > Range.MAX_RANGES) {
            throw new IllegalArgumentException("a subscription has at most " + Range.MAX_RANGES + " addresses");
        }
        this.request = Cyclic.every(interval, List.of(plan.item()));
    }

    CompletableFuture<Subscription> start() {
        return session.run(info -> {
            if (UserData.ANSWER_OVERHEAD + 6 + plan.item().valueOctets() > info.pduLength()) {
                return CompletableFuture.failedFuture(new IllegalArgumentException("the values do not fit in one message "
                        + "of " + info.pduLength() + " octets; make several subscriptions"));
            }
            return session.submit(UserData.request(Cyclic.GROUP, Cyclic.CHANGES, request.encode()).pdu(0))
                    .thenApply(this::accepted);
        });
    }

    private Subscription accepted(Pdu pdu) {
        if (pdu.type() != Pdu.USER_DATA) {
            throw new S7ErrorException(WHAT, pdu.error());
        }
        UserData answer = UserData.decode(pdu);
        if (answer.error() != 0) {
            throw new S7ErrorException(WHAT, answer.error());
        }
        id = answer.sequence();
        values = null;
        last = null;
        if (closed) {
            end();
            return this;
        }
        try {
            subscriber.values(answer.data());
        } catch (MalformedMessageException e) {
            end(); // The CPU started it: without this, it sends its messages until the connection ends.
            throw e;
        }
        session.subscribe(id, subscriber);
        return this;
    }

    /** What the session gives. Loop thread only. */
    private final class Receiver implements Session.Subscriber {

        @Override
        public void values(S7Data data) {
            List<Range.Value> now = new ArrayList<>(Cyclic.values(plan.ranges(), data));
            for (int i = 0; i < now.size(); i++) {
                if (now.get(i).code().equals(Range.UNCHANGED)) {
                    if (values == null) {
                        throw new MalformedMessageException("the first message of a subscription has no value");
                    }
                    now.set(i, values.get(i));
                }
            }
            values = now;
            List<ReadResult> before = last;
            List<ReadResult> results = new ArrayList<>();
            Instant time = Instant.now();
            int message = variables.nextMessage();
            for (int i = 0; i < addresses.size(); i++) {
                results.add(S7Client.result(addresses.get(i), plan.octets(i, now, time, message), charset));
            }
            last = results;
            List<ReadResult> changes = new ArrayList<>();
            for (int i = 0; i < results.size(); i++) {
                if (before == null || !Watch.same(before.get(i), results.get(i))) {
                    changes.add(results.get(i));
                }
            }
            tell(() -> changes.forEach(r -> {
                if (!closed) {
                    core.guard(() -> listener.changed(r));
                }
            }));
        }

        @Override
        public void lost(S7Exception failure) {
            retry(failure);
        }
    }

    private void tell(Runnable call) {
        try {
            core.callbacks().execute(call);
        } catch (RejectedExecutionException e) {
            closed = true; // The client is closed.
        }
    }

    private void retry(Throwable failure) {
        if (closed) {
            return;
        }
        S7Exception reason = Core.cause(failure) instanceof S7Exception s ? s
                : new ConnectionClosedException(String.valueOf(failure.getMessage()));
        tell(() -> core.guard(() -> listener.failed(reason)));
        if (session.isClosed()) {
            closed = true;
            return;
        }
        Duration delay = request.interval().compareTo(RETRY) > 0 ? request.interval() : RETRY;
        try {
            core.loop().execute(() -> core.loop().schedule(delay, () -> {
                if (!closed) {
                    start().whenComplete((s, again) -> {
                        if (again != null) {
                            retry(again);
                        }
                    });
                }
            }));
        } catch (RejectedExecutionException e) {
            closed = true; // The client is closed.
        }
    }

    private void end() {
        // Without an answer, the connection ends, and the subscription with it.
        session.submit(UserData.request(Cyclic.GROUP, Cyclic.END, Cyclic.end(id)).pdu(0));
    }

    /**
     * Ends the messages, and asks the CPU to end the subscription. A callback that runs at this moment can still end. A
     * second call does nothing.
     */
    @Override
    public void close() {
        closed = true;
        try {
            core.loop().execute(() -> {
                if (session.unsubscribe(id, subscriber)) {
                    end();
                }
            });
        } catch (RejectedExecutionException e) {
            return; // The client is closed: the connection ended.
        }
    }
}

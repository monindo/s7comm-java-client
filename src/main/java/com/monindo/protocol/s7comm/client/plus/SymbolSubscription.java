package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7TimeoutException;
import com.monindo.protocol.s7comm.client.internal.Core;
import com.monindo.protocol.s7comm.client.internal.PlusSession;
import com.monindo.protocol.s7comm.client.internal.PlusVariables;
import com.monindo.protocol.s7comm.client.internal.PlusVariables.Outcome;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.Notification;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import com.monindo.protocol.s7comm.transport.EventLoop;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

/**
 * Variables whose values the CPU sends by itself: all of them first, then each change that it sees in its cycle. After a
 * lost connection or a change of the program, the subscription starts again, and the listener gets every value again.
 *
 * <p>{@link S7PlusClient#subscribe} makes one. A long list takes several subscriptions of the CPU; their values do not
 * come at the same moment.
 */
public final class SymbolSubscription implements AutoCloseable {

    private static final Duration RETRY = Duration.ofSeconds(1);
    private static final int CREDIT = 10;
    private static final int STEP = 5;
    private static final int TICKS = 255;
    private static final int MOST_OCTETS = 900;

    private final Core core;
    private final PlusSession session;
    private final PlusVariables variables;
    private final SymbolService service;
    private final PlusLimits limits;
    private final Duration cycle;
    private final Mailbox mailbox;
    private final Runnable follower = () -> again(new ConnectionClosedException(
            "the program of the CPU changed: the subscription starts again"));
    /** What to subscribe to. After the first start, each name has its type. Loop thread only, like all below. */
    private List<SymbolService.Wanted> wanted;
    private List<SymbolService.Found> found = List.of();
    /** The last value of each element, or null before the first one. */
    private Outcome[][] values = {};
    private SymbolResult[] told = {};
    private List<Part> parts = List.of();
    private PlusVariables.Program program;
    /** Changes with each start. */
    private Object run = new Object();
    private EventLoop.Timer quiet;
    /** The listener knows about a loss, and not about a new start. */
    private S7Exception loss;
    private boolean started;
    private volatile Instant lastSign = Instant.now();
    private volatile boolean closed;

    SymbolSubscription(Core core, PlusSession session, PlusVariables variables, SymbolService service, PlusLimits limits,
            List<String> names, Duration cycle, SymbolListener listener) {
        if (names.isEmpty() || cycle.compareTo(Duration.ofMillis(10)) < 0 || cycle.compareTo(Duration.ofHours(1)) > 0) {
            throw new IllegalArgumentException("a subscription needs a name, and a cycle of 10 ms to 1 hour");
        }
        this.core = core;
        this.session = session;
        this.variables = variables;
        this.service = service;
        this.limits = limits;
        this.wanted = names.stream().map(SymbolService.Wanted::of).toList();
        this.cycle = cycle;
        this.mailbox = new Mailbox(core, listener);
    }

    /** One element of a variable. */
    private record Element(int variable, int index, ItemAddress address) {
    }

    /** One subscription of the CPU. */
    private final class Part implements PlusSession.Subscriber {
        private final List<Element> elements;
        private int counter;
        private long id;
        private int credit = CREDIT;
        private Instant sign = Instant.now();

        Part(List<Element> elements) {
            this.elements = elements;
        }

        private PlusRequests.Body request() {
            List<PlusRequests.Reference> references = new ArrayList<>();
            for (Element e : elements) {
                references.add(new PlusRequests.Reference(references.size() + 1L, variables.sent(e.address)));
            }
            return PlusRequests.subscribe(session.container(), references, cycle.toMillis(), CREDIT, Math.max(counter, 1));
        }

        private boolean fits() {
            PlusRequests.Body b = request();
            return b.head().length() + b.tail().length() <= MOST_OCTETS;
        }

        private CompletableFuture<Void> create() {
            counter = session.nextSubscription();
            return session.submit(request()).thenAccept(answer -> {
                PlusRequests.Created c = PlusRequests.created(answer, false);
                c.result().check("the subscription");
                if (c.ids().isEmpty()) {
                    throw new MalformedMessageException("the CPU gave no number to the subscription");
                }
                id = c.ids().get(0);
                session.subscribe(id, this);
            });
        }

        @Override
        public void values(Notification n) {
            if (n.counter() != counter) {
                return; // It belongs to an earlier subscription with the same number.
            }
            sign = Instant.now();
            sign();
            n.values().forEach((reference, value) -> set(reference, new Outcome(value, n.octets().get(reference), null, Optional.empty(), 0,
                    sign)));
            n.errors().forEach(reference -> set(reference,
                    new Outcome(null, null, new ReturnValue(ReturnValue.NO_VARIABLE), Optional.empty(), 0, sign)));
            if (n.tick() >= credit - 1) {
                credit = (credit + STEP) % TICKS;
                credit = credit == 0 ? STEP : credit;
                session.credit(id, credit);
            }
            tell();
        }

        private void set(long reference, Outcome outcome) {
            if (reference >= 1 && reference <= elements.size()) {
                Element e = elements.get((int) reference - 1);
                values[e.variable][e.index] = outcome;
            }
        }

        @Override
        public void lost(S7Exception failure) {
            again(failure);
        }

        private void end() {
            if (id != 0 && session.unsubscribe(id, this)) {
                session.submit(PlusRequests.delete(id)); // Without an answer, the connection ends, and all with it.
            }
        }
    }

    private void sign() {
        lastSign = parts.stream().map(p -> p.sign).min(Instant::compareTo).orElseGet(Instant::now);
    }

    /**
     * Returns the last sign that the CPU serves this subscription. A value that does not change gives no message, so the
     * client also reads the values when the CPU was silent for {@link PlusLimits#quietCheck()}. If this time is much
     * older than that, do not trust the last values.
     *
     * @return the time, by the clock of the client; of a long list, that of the part that was silent the longest
     */
    public Instant lastSign() {
        return lastSign;
    }

    CompletableFuture<SymbolSubscription> start() {
        run = new Object();
        Object mine = run;
        return session.run(info -> variables.program().thenCompose(now -> {
            if (closed || mine != run) {
                return CompletableFuture.completedFuture(this);
            }
            program = now;
            found = wanted.stream().map(w -> SymbolService.find(now, w)).toList();
            List<Part> cut = cut();
            if (cut.size() > limits.subscriptions()) {
                throw new OverloadException("the names need " + cut.size() + " subscriptions of the CPU; see PlusLimits"
                        + " subscriptions");
            }
            values = found.stream().map(f -> new Outcome[f.items().size()]).toArray(Outcome[][]::new);
            told = new SymbolResult[found.size()];
            parts = cut;
            CompletableFuture<Void> all = CompletableFuture.completedFuture(null);
            for (Part p : cut) {
                all = all.thenCompose(x -> p.create());
            }
            return all.thenApply(x -> opened(mine));
        })).whenComplete((s, failure) -> {
            if (failure != null) {
                onLoop(() -> {
                    if (mine == run) {
                        end();
                    }
                });
            }
        });
    }

    private List<Part> cut() {
        List<Part> l = new ArrayList<>();
        List<Element> now = new ArrayList<>();
        for (int i = 0; i < found.size(); i++) {
            List<ItemAddress> items = found.get(i).items();
            for (int k = 0; k < items.size(); k++) {
                now.add(new Element(i, k, items.get(k)));
                if (now.size() > 1 && !new Part(now).fits()) {
                    Element last = now.remove(now.size() - 1);
                    l.add(new Part(List.copyOf(now)));
                    now.clear();
                    now.add(last);
                }
            }
        }
        if (!now.isEmpty()) {
            l.add(new Part(List.copyOf(now)));
        }
        return l;
    }

    private SymbolSubscription opened(Object mine) {
        if (closed || mine != run) {
            return this;
        }
        if (loss != null) {
            loss = null;
            mailbox.restarted();
        }
        if (!started) {
            started = true;
            variables.follow(follower);
        }
        // From now on, each name must keep its type.
        wanted = found.stream().map(f -> f.failure() != null ? f.wanted()
                : new SymbolService.Wanted(f.wanted().name(), SymbolService.symbol(f.variable()))).toList();
        parts.forEach(p -> p.sign = Instant.now());
        sign();
        tell();
        watch(mine);
        return this;
    }

    /** Gives the listener what is new. */
    private void tell() {
        if (loss != null) {
            return; // Not every part is open yet.
        }
        for (int i = 0; i < found.size(); i++) {
            if (Arrays.stream(values[i]).allMatch(Objects::nonNull)) {
                SymbolResult r = service.result(found.get(i), List.of(values[i]));
                if (!r.sameAs(told[i])) {
                    told[i] = r;
                    mailbox.value(i, r);
                    if (variables.suspicious(found.get(i).items(), List.of(values[i]))) {
                        variables.after(program); // If the program changed, the follower starts again.
                    }
                }
            }
        }
    }

    // A silent CPU.

    private void watch(Object mine) {
        quiet = core.loop().schedule(limits.quietCheck(), () -> {
            if (closed || mine != run) {
                return;
            }
            Instant old = Instant.now().minus(limits.quietCheck());
            List<Part> silent = parts.stream().filter(p -> !p.sign.isAfter(old)).toList();
            if (silent.isEmpty()) {
                watch(mine);
                return;
            }
            compare(mine, silent, () -> {
                // The change can be on its way: the CPU has two cycles to send it.
                quiet = core.loop().schedule(cycle.multipliedBy(2).plus(RETRY), () -> compare(mine, silent,
                        () -> again(new S7TimeoutException("the CPU stopped to send the changes of a subscription"))));
            });
        });
    }

    /** Reads what the silent parts should have sent. */
    private void compare(Object mine, List<Part> silent, Runnable different) {
        if (closed || mine != run) {
            return;
        }
        List<Part> still = silent.stream().filter(p -> !p.sign.isAfter(Instant.now().minus(limits.quietCheck()))).toList();
        List<Element> elements = still.stream().flatMap(p -> p.elements.stream()).toList();
        variables.read(elements.stream().map(Element::address).toList()).thenAccept(now -> {
            if (closed || mine != run) {
                return; // Without a connection, the loss already started it again.
            }
            boolean same = true;
            for (int i = 0; i < now.size(); i++) {
                Element e = elements.get(i);
                Outcome last = values[e.variable][e.index];
                same &= last != null && last.sameValue(now.get(i));
            }
            if (same) {
                still.forEach(p -> p.sign = Instant.now());
                sign();
                watch(mine);
            } else {
                different.run();
            }
        });
    }

    // A new start.

    private void again(S7Exception failure) {
        if (closed || !started) {
            return;
        }
        run = new Object();
        end();
        if (loss == null) {
            loss = failure;
            mailbox.lost(failure);
        }
        Object mine = run;
        core.loop().schedule(RETRY, () -> {
            if (!closed && mine == run) {
                start().whenComplete((s, again) -> {
                    if (again != null) {
                        onLoop(() -> again(Core.cause(again) instanceof S7Exception e ? e
                                : new ConnectionClosedException(String.valueOf(Core.cause(again).getMessage()))));
                    }
                });
            }
        });
    }

    private void end() {
        if (quiet != null) {
            quiet.cancel();
        }
        parts.forEach(Part::end);
        parts = List.of();
    }

    private void onLoop(Runnable action) {
        try {
            core.loop().execute(action);
        } catch (RejectedExecutionException e) {
            mailbox.close(); // The client is closed.
        }
    }

    /**
     * Ends the messages, and asks the CPU to end the subscription. A callback that runs at this moment can still end. A
     * second call does nothing.
     */
    @Override
    public void close() {
        closed = true;
        mailbox.close();
        onLoop(() -> {
            run = new Object();
            variables.unfollow(follower);
            end();
        });
    }
}

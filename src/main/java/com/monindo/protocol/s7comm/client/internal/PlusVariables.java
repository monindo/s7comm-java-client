package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7PlusErrorException;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.client.PartialWriteException;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.PlusObject;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import com.monindo.protocol.s7comm.plus.SymbolTree;
import com.monindo.protocol.s7comm.plus.TypeMember;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;

/** Reads, writes and the names of the variables. Loop thread only, inside {@link PlusSession#run}. */
public final class PlusVariables {

    private static final int MOST_ITEMS = 50;
    private static final int LONGEST_REQUEST = 900;
    /** The header, the frame and the largest integrity id. */
    private static final int OVERHEAD = 27;
    /** The octets of a read without items. */
    private static final int EMPTY_REQUEST = 48;
    private static final int BLOCK_MASK = 0xFFFF;
    private static final long TYPE_OF_BLOCK = 1;

    /**
     * A data block.
     *
     * @param number its number
     * @param name   its name
     * @param type   the number of its type, or 0 if the block has no values
     */
    public record Block(int number, String name, long type) {
    }

    /**
     * What the CPU told about its program.
     *
     * @param blocks the data blocks by number
     * @param tree   the names
     */
    public record Program(List<Block> blocks, SymbolTree tree) {

        /** Copies the list. */
        public Program {
            blocks = List.copyOf(blocks);
        }
    }

    /**
     * The outcome of one item of a read.
     *
     * @param value   the value, or {@code null}
     * @param octets  the value as the CPU sent it, or {@code null}
     * @param error   why the CPU gave none, or {@code null}
     * @param failure why there is no answer for the item, or empty
     * @param message the number of the answer
     * @param time    when the answer or the failure came
     */
    public record Outcome(PlusValue value, S7Data octets, ReturnValue error, Optional<S7Exception> failure, int message,
            Instant time) {

        /**
         * Compares what the CPU holds, whatever the form of the message.
         *
         * @param other another outcome of the same item
         * @return {@code true} if both have the same elements, or both have none
         */
        public boolean sameValue(Outcome other) {
            return value == null || other.value == null ? value == other.value
                    : value.elements().equals(other.value.elements());
        }
    }

    private static final Duration SPACE = Duration.ofSeconds(5);
    private static final Duration MOST_SPACE = Duration.ofMinutes(5);

    private final PlusSession session;
    private final Consumer<Boolean> onChange;
    private final boolean checks;
    private final List<Runnable> followers = new ArrayList<>();
    private CompletableFuture<Program> program;
    private int programGeneration = -1;
    /** The last program that was complete, also of an earlier connection. */
    private Program known;
    private int knownGeneration = -1;
    /** When an error of a variable made the client ask again, and how long it does not do so after that. */
    private long asked;
    private Duration space = Duration.ZERO;
    private int messages;

    /**
     * The variables of a session.
     *
     * @param session  the session
     * @param checks   {@code false} to send no checksums
     * @param onChange learns that the program changed, and if it did so while the connection was open
     */
    public PlusVariables(PlusSession session, boolean checks, Consumer<Boolean> onChange) {
        this.session = session;
        this.checks = checks;
        this.onChange = onChange;
    }

    /** Forgets the names: the next use asks the CPU again. */
    public void forget() {
        program = null;
    }

    /**
     * Adds code to run when the program changed while the connection was open.
     *
     * @param follower the code; it runs on the loop thread
     */
    public void follow(Runnable follower) {
        followers.add(follower);
    }

    /**
     * Removes the code of {@link #follow}.
     *
     * @param follower the code
     */
    public void unfollow(Runnable follower) {
        followers.remove(follower);
    }

    /**
     * The names of the program. They are asked once for each connection.
     *
     * @return the program
     */
    public CompletableFuture<Program> program() {
        if (program == null || programGeneration != session.generation() || program.isCompletedExceptionally()) {
            int mine = session.generation();
            programGeneration = mine;
            program = blocks().thenCompose(this::types).thenApply(p -> loaded(p, mine));
        }
        return program.copy(); // The caller cannot complete the one that is kept.
    }

    private Program loaded(Program now, int generation) {
        Program before = known;
        boolean open = knownGeneration == generation;
        known = now;
        knownGeneration = generation;
        if (before == null) {
            return now;
        }
        if (before.equals(now)) {
            known = before;
            return before; // The same object: what was found with it is still good.
        }
        space = Duration.ZERO;
        onChange.accept(open);
        if (open) {
            List.copyOf(followers).forEach(Runnable::run);
        }
        return now;
    }

    /**
     * Tells whether the errors of a variable can come from a change of the program. No error means only this.
     *
     * @param items    the addresses
     * @param outcomes their outcomes
     * @return {@code true} if an address with a checksum was refused, and not for another reason
     */
    public boolean suspicious(List<ItemAddress> items, List<Outcome> outcomes) {
        for (int i = 0; i < items.size(); i++) {
            ReturnValue e = outcomes.get(i).error();
            if (e != null && suspicious(items.get(i), e)) {
                return true;
            }
        }
        return false;
    }

    private boolean suspicious(ItemAddress item, ReturnValue error) {
        return checks && item.check() != 0 && error.canBeChecksum();
    }

    /**
     * Asks for the names again after an error that can come from a change of the program. If the names are the same, it waits
     * before it does so again: 5 s, then longer each time, up to 5 min. So a variable that always fails costs the CPU
     * little.
     *
     * @param old the program that gave the address
     * @return the program of now: the same object if nothing changed, or if it is too early to ask
     */
    public CompletableFuture<Program> after(Program old) {
        if (known != old || program == null || !program.isDone()) {
            return program(); // Another request asked already.
        }
        long now = System.nanoTime();
        if (!space.isZero() && now - asked < space.toNanos()) {
            return CompletableFuture.completedFuture(old);
        }
        asked = now;
        Duration next = space.isZero() ? SPACE : space.multipliedBy(2);
        space = next.compareTo(MOST_SPACE) > 0 ? MOST_SPACE : next;
        forget();
        return program();
    }

    /**
     * Tells if the CPU can check that the program is still the one that gave the addresses.
     *
     * @param items the addresses
     * @return {@code true} if each address is sent with a checksum
     */
    public boolean proven(List<ItemAddress> items) {
        return checks && items.stream().allMatch(a -> a.check() != 0);
    }

    /**
     * The address to send.
     *
     * @param item the address
     * @return the same without its checksum, if the client must not send any
     */
    public ItemAddress sent(ItemAddress item) {
        return checks ? item : item.withCheck(0);
    }

    private List<ItemAddress> sent(List<ItemAddress> items) {
        return items.stream().map(this::sent).toList();
    }

    private CompletableFuture<List<PlusObject>> explore(long object, List<Long> attributes, String what) {
        return session.submit(PlusRequests.explore(object, attributes))
                .thenApply(body -> PlusRequests.explored(body, what));
    }

    private CompletableFuture<List<Block>> blocks() {
        return explore(Ids.PROGRAM, List.of(Ids.NAME, Ids.BLOCK_NUMBER), "the list of the blocks").thenCompose(objects -> {
            Map<Integer, String> names = new java.util.TreeMap<>();
            collect(objects, names);
            List<Integer> numbers = List.copyOf(names.keySet());
            List<ItemAddress> types = numbers.stream()
                    .map(n -> ItemAddress.of(Ids.DATA_BLOCK + n, List.of(TYPE_OF_BLOCK))).toList();
            return read(types).thenApply(outcomes -> {
                outcomes.stream().flatMap(o -> o.failure().stream()).findFirst().ifPresent(e -> {
                    throw e;
                });
                List<Block> l = new ArrayList<>();
                for (int i = 0; i < numbers.size(); i++) {
                    PlusValue v = outcomes.get(i).value();
                    long type = v != null && v.type() == PlusValue.RID ? v.asNumber() : 0;
                    l.add(new Block(numbers.get(i), names.get(numbers.get(i)), type));
                }
                return l;
            });
        });
    }

    private static void collect(List<PlusObject> objects, Map<Integer, String> names) {
        for (PlusObject o : objects) {
            if (o.type() == Ids.CLASS_DATA_BLOCK && (o.relation() & ~(long) BLOCK_MASK) == Ids.DATA_BLOCK) {
                names.put((int) o.relation() & BLOCK_MASK, o.name());
            }
            collect(o.children(), names);
        }
    }

    private CompletableFuture<Program> types(List<Block> blocks) {
        return explore(Ids.TYPES, List.of(), "the types of the variables").thenApply(objects -> {
            Map<Long, List<TypeMember>> types = new HashMap<>();
            PlusObject container = PlusObject.find(objects, Ids.CLASS_TYPES);
            if (container != null) {
                container.children().forEach(t -> types.putIfAbsent(t.relation(), t.members()));
            }
            List<SymbolTree.Root> roots = new ArrayList<>();
            for (Block b : blocks) {
                if (b.type() != 0 && !b.name().isEmpty()) {
                    roots.add(new SymbolTree.Root(b.name(), Ids.DATA_BLOCK + b.number(), b.type()));
                }
            }
            roots.add(new SymbolTree.Root("", Ids.INPUTS, Ids.TYPE_INPUTS));
            roots.add(new SymbolTree.Root("", Ids.OUTPUTS, Ids.TYPE_OUTPUTS));
            roots.add(new SymbolTree.Root("", Ids.MARKERS, Ids.TYPE_MARKERS));
            return new Program(blocks, new SymbolTree(roots, types));
        });
    }

    /**
     * Reads values, in as many requests as necessary. A request without an answer fails its own items only.
     *
     * @param items the addresses
     * @return an outcome for each address, in order
     */
    public CompletableFuture<List<Outcome>> read(List<ItemAddress> items) {
        List<ItemAddress> all = sent(items);
        List<CompletableFuture<List<Outcome>>> parts = new ArrayList<>();
        int from = 0;
        while (from < all.size()) {
            int to = from;
            int size = EMPTY_REQUEST;
            while (to < all.size() && to - from < MOST_ITEMS && size + size(all.get(to)) <= LONGEST_REQUEST) {
                size += size(all.get(to++));
            }
            List<ItemAddress> part = all.subList(from, Math.max(to, from + 1));
            parts.add(outcomes(session.submit(PlusRequests.read(part)), part.size()));
            from += part.size();
        }
        return joined(parts);
    }

    /**
     * Reads values in one request, before the requests that wait. Only in the action that handles an answer.
     *
     * @param items the addresses; the caller checked that they fit
     * @return an outcome for each address, in order
     */
    public CompletableFuture<List<Outcome>> readNext(List<ItemAddress> items) {
        return outcomes(session.submitNext(PlusRequests.read(sent(items))), items.size());
    }

    /** The octets of an address: each number has 7 bits in an octet. */
    private static int size(ItemAddress a) {
        return octets(a.check()) + octets(a.area()) + octets(a.ids().size() + 1L) + octets(a.subArea())
                + a.ids().stream().mapToInt(PlusVariables::octets).sum();
    }

    private static int octets(long number) {
        return Math.max(1, (Long.SIZE - Long.numberOfLeadingZeros(number) + 6) / 7);
    }

    private CompletableFuture<List<Outcome>> outcomes(CompletableFuture<S7Data> answer, int count) {
        return answer.thenApply(body -> {
            PlusRequests.Items items = PlusRequests.items(body, true);
            items.result().check("the read");
            messages = messages % Integer.MAX_VALUE + 1;
            Instant now = Instant.now();
            List<Outcome> l = new ArrayList<>();
            for (int i = 1; i <= count; i++) {
                ReturnValue error = items.errors().get(i);
                l.add(new Outcome(error == null ? items.values().get(i) : null, error == null ? items.octets().get(i) : null,
                        error, Optional.empty(), messages, now));
            }
            return l;
        }).exceptionally(failure -> {
            if (!(Core.cause(failure) instanceof S7Exception e)) {
                throw new CompletionException(Core.cause(failure));
            }
            session.undecoded(e);
            return Collections.nCopies(count, new Outcome(null, null, null, Optional.of(session.access(e)), 0,
                    Instant.now()));
        });
    }

    private static <T> CompletableFuture<List<T>> joined(List<CompletableFuture<List<T>>> parts) {
        return CompletableFuture.allOf(parts.toArray(CompletableFuture[]::new)).thenApply(done -> {
            List<T> l = new ArrayList<>();
            parts.forEach(p -> l.addAll(p.join()));
            return l;
        });
    }

    /** The end of the items that go into one request with the item {@code from}. */
    private static int end(List<ItemAddress> items, List<PlusValue> values, int from) {
        int to = from;
        int size = EMPTY_REQUEST;
        while (to < items.size() && to - from < MOST_ITEMS) {
            int more = size(items.get(to)) + 2 + values.get(to).encoded().length();
            if (to > from && size + more > LONGEST_REQUEST) {
                break;
            }
            size += more;
            to++;
        }
        return to;
    }

    /**
     * Tells whether the addresses can be read in one request.
     *
     * @param items the addresses
     * @return {@code true} if one request is enough
     */
    public static boolean together(List<ItemAddress> items) {
        return items.size() <= MOST_ITEMS
                && EMPTY_REQUEST + items.stream().mapToInt(PlusVariables::size).sum() <= LONGEST_REQUEST;
    }

    /**
     * Tells whether a write needs one request only.
     *
     * @param items  the addresses
     * @param values the values
     * @return {@code true} if the CPU gets all of them together
     */
    public static boolean together(List<ItemAddress> items, List<PlusValue> values) {
        return end(items, values, 0) == items.size();
    }

    /** One request of a write. */
    private record Part(PlusRequests.Body body, List<ItemAddress> items, List<PlusValue> values) {

        int octets() {
            return values.stream().mapToInt(v -> v.encoded().length()).sum();
        }
    }

    /**
     * Writes one variable, in as many requests as necessary. Each request waits for the answer of the one before it, and
     * after a failure no other one is sent.
     *
     * @param what     the variable, for a failure
     * @param unproven the addresses
     * @param values   the values
     * @param program  the program that gave the addresses, or {@code null}
     * @return the end of the write
     * @throws IllegalArgumentException if one value alone is too long
     */
    public CompletableFuture<Void> write(String what, List<ItemAddress> unproven, List<PlusValue> values, Program program) {
        List<ItemAddress> items = sent(unproven);
        List<Part> parts = new ArrayList<>();
        int from = 0;
        while (from < items.size()) {
            int to = end(items, values, from);
            PlusRequests.Body body = PlusRequests.write(items.subList(from, to), values.subList(from, to));
            if (body.head().length() + OVERHEAD > LONGEST_REQUEST && to == from + 1) {
                throw new IllegalArgumentException("one value is longer than a request can be: " + LONGEST_REQUEST
                        + " octets");
            }
            parts.add(new Part(body, items.subList(from, to), values.subList(from, to)));
            from = to;
        }
        return write(what, program, parts, 0, 0, parts.stream().mapToInt(Part::octets).sum());
    }

    private CompletableFuture<Void> write(String what, Program program, List<Part> parts, int at, int confirmed, int total) {
        if (at == parts.size()) {
            return CompletableFuture.completedFuture(null);
        }
        Part part = parts.get(at);
        // The first one waits for its turn, the others follow at once.
        CompletableFuture<S7Data> answer = at == 0 ? session.submit(part.body) : session.submitNext(part.body);
        return answer.thenApply(body -> {
            PlusRequests.Items items = PlusRequests.items(body, false);
            items.result().check("the write");
            return items;
        }).handle((items, failure) -> {
            if (failure != null) {
                Throwable cause = Core.cause(failure);
                return CompletableFuture.<Void>failedFuture(cause instanceof S7Exception e
                        ? partial(what, confirmed, total, session.access(e)) : cause);
            }
            if (items.errors().isEmpty()) {
                return write(what, program, parts, at + 1, confirmed + part.octets(), total);
            }
            int good = confirmed;
            boolean suspicious = false;
            for (int i = 1; i <= part.values.size(); i++) {
                ReturnValue error = items.errors().get(i);
                good += error != null ? 0 : part.values.get(i - 1).encoded().length();
                suspicious |= error != null && suspicious(part.items.get(i - 1), error);
            }
            int written = good;
            ReturnValue error = items.errors().values().iterator().next();
            return (suspicious && program != null ? changed(what, program, error)
                    : CompletableFuture.completedFuture(refused(what, error)))
                    .<Void>thenApply(e -> {
                        throw partial(what, written, total, e);
                    });
        }).thenCompose(next -> next);
    }

    private static S7Exception partial(String what, int confirmed, int total, S7Exception failure) {
        return confirmed == 0 ? failure : new PartialWriteException(what, confirmed, total, failure);
    }

    private S7Exception refused(String what, ReturnValue error) {
        return session.access(new S7PlusErrorException(what, error.bits()));
    }

    /**
     * Finds out why the CPU refused a variable with a checksum. The write is not sent again in any case.
     *
     * @param what  the variable
     * @param old   the program that gave the address
     * @param error the error
     * @return the failure to report; the stage does not fail
     */
    private CompletableFuture<S7Exception> changed(String what, Program old, ReturnValue error) {
        return after(old).handle((now, failure) -> failure == null && now == old ? same(what, error)
                : failure == null ? changed(what) : refused(what, error));
    }

    /**
     * The failure of a variable that the CPU refused although the names are the same.
     *
     * @param what  the variable
     * @param error the error
     * @return the failure
     */
    private S7Exception same(String what, ReturnValue error) {
        return error.isInvalidChecksum() ? new S7SymbolException(S7SymbolException.Reason.PROGRAM_CHANGED, "the CPU refused"
                + " the checksum of " + what + ", but its names are the same; see S7PlusClient.Builder sendChecksums",
                Delivery.ANSWERED) : refused(what, error);
    }

    /**
     * The failure of a variable of an earlier program.
     *
     * @param what the variable
     * @return the failure
     */
    private static S7SymbolException changed(String what) {
        return new S7SymbolException(S7SymbolException.Reason.PROGRAM_CHANGED, "the CPU refused " + what
                + ": its program changed after the client asked for the names", Delivery.ANSWERED);
    }

    /**
     * Reads an attribute.
     *
     * @param object    the object
     * @param attribute the attribute
     * @param what      what it is, for a failure
     * @return the value
     */
    public CompletableFuture<PlusValue> attribute(long object, long attribute, String what) {
        return session.submit(PlusRequests.attribute(object, attribute))
                .thenApply(body -> PlusRequests.attributeAnswer(body, what));
    }

    /**
     * Writes an attribute.
     *
     * @param object    the object
     * @param attribute the attribute
     * @param value     the value
     * @param what      what it is, for a failure
     * @return the end of the write
     */
    public CompletableFuture<Void> setAttribute(long object, long attribute, PlusValue value, String what) {
        return session.submit(PlusRequests.setAttribute(object, attribute, value)).thenApply(body -> {
            new ReturnValue(com.monindo.protocol.s7comm.plus.Vlq.u64(new com.monindo.protocol.s7comm.codec.Reader(body)))
                    .check(what);
            return null;
        });
    }

    /**
     * The operating state.
     *
     * @return the code
     */
    public CompletableFuture<Integer> state() {
        return explore(Ids.CPU_UNIT, List.of(), "the operating state").thenApply(objects -> {
            for (PlusObject o : objects) {
                PlusValue v = o.attributes().get(Ids.STATE);
                PlusValue member = v == null ? null : v.asStruct().members().get(Ids.STATE_MEMBER);
                if (member != null) {
                    return (int) member.asNumber();
                }
            }
            throw new MalformedMessageException("the CPU did not tell its operating state");
        });
    }

    /**
     * Makes the failure of an item.
     *
     * @param what    the item
     * @param outcome its outcome, without a value
     * @return the failure
     */
    public S7Exception failure(String what, Outcome outcome) {
        if (outcome.failure().isPresent()) {
            return outcome.failure().get();
        }
        return outcome.error() == null ? new MalformedMessageException("the CPU sent no value for " + what)
                : same(what, outcome.error());
    }

    /**
     * The octets of a blob.
     *
     * @param outcome the outcome
     * @param what    the item, for a failure
     * @param length  the number of octets that were asked
     * @return the octets
     */
    public S7Data octets(Outcome outcome, String what, int length) {
        if (outcome.value() == null) {
            throw failure(what, outcome);
        }
        S7Data d = outcome.value().asOctets();
        if (d.length() != length) {
            throw new MalformedMessageException("the CPU sent another number of octets than asked");
        }
        return d;
    }
}

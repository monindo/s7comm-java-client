package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.ConnectionClosedException;
import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.ReturnCode;
import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.TextLengthException;
import com.monindo.protocol.s7comm.client.ConnectionInfo;
import com.monindo.protocol.s7comm.codec.DataItem;
import com.monindo.protocol.s7comm.codec.Item;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Range;
import com.monindo.protocol.s7comm.codec.Values;
import com.monindo.protocol.s7comm.codec.Variables;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.support.Failures;
import java.nio.charset.Charset;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.IntStream;

/** Reads and writes variables. It cuts them into pieces, and puts the pieces into jobs that fit in the messages. */
public final class VariableService {

    private static final String SPLIT = "the value does not fit in one message of the CPU, and a write in several steps "
            + "lets the program of the CPU see a part of it; permit this with S7Client.Builder allowSplitWrites";

    private final Session session;
    private final boolean splitWrites;
    private final boolean rangeReads;
    private final Runnable retry;
    /** What is known about each plan. Loop thread only. */
    private final Map<Object, Known> plans = new WeakHashMap<>();
    private int messages;

    /**
     * The service of one client.
     *
     * @param session     the connection
     * @param splitWrites {@code true} to write a long value in several steps
     * @param rangeReads  {@code true} to read data blocks with the short address form
     * @param retry       runs before a read is repeated after a lost connection; {@code null} to repeat nothing
     */
    public VariableService(Session session, boolean splitWrites, boolean rangeReads, Runnable retry) {
        this.retry = retry;
        this.rangeReads = rangeReads;
        this.session = session;
        this.splitWrites = splitWrites;
    }

    /**
     * The number of the next message with values. Loop thread only.
     *
     * @return 1 or more
     */
    public int nextMessage() {
        messages = messages % Integer.MAX_VALUE + 1;
        return messages;
    }

    /** A part of the variable of number {@code owner}, with the octets to write or without. */
    private record Piece(int owner, Item item, S7Data data) {
    }

    /**
     * The octets of a variable, or why there are none.
     *
     * @param data    the octets, empty after a failure
     * @param reason  the failure, or empty after a success
     * @param time    when the answer or the failure came
     * @param message the number of the message that had all the octets, or 0
     */
    public record Octets(S7Data data, Optional<S7Exception> reason, Instant time, int message) {

        static Octets of(S7Data data, Instant time, int message) {
            return new Octets(data, Optional.empty(), time, message);
        }

        static Octets failed(S7Exception failure) {
            return new Octets(S7Data.empty(), Optional.of(failure), Instant.now(), 0);
        }

        /** {@return the failure, or {@code null} after a success} */
        public S7Exception failure() {
            return reason.orElse(null);
        }

        /**
         * Gives the octets.
         *
         * @return the octets
         * @throws S7Exception the failure
         */
        public S7Data get() {
            reason.ifPresent(e -> {
                throw e;
            });
            return data;
        }
    }

    /**
     * What a write did for one address.
     *
     * @param failure   the reason why the value is not in the CPU, or empty after a success
     * @param confirmed the octets that the CPU confirmed
     * @param total     the octets of the whole write
     */
    public record Written(Optional<S7Exception> failure, int confirmed, int total) {
    }

    private static int padded(int octets) {
        return octets + (octets & 1);
    }

    /** Cuts a variable into pieces of at most {@code room} octets. A number is never cut. */
    private static List<Piece> cut(int owner, S7Address a, S7Data data, int room) {
        Item whole = Item.of(a);
        int octets = whole.valueOctets();
        if (octets <= room) {
            return List.of(new Piece(owner, whole, data));
        }
        int unit = a.elementOctets() > 0 && a.elementOctets() <= room ? a.elementOctets() : 1;
        int step = room / unit * unit;
        List<Piece> pieces = new ArrayList<>();
        for (int from = 0; from < octets; from += step) {
            int length = Math.min(step, octets - from);
            Item item = a.area().numbered()
                    ? new Item(whole.size(), length / 2, 0, whole.area(), a.start() + from / 2)
                    : Item.octets(a.area(), a.dataBlock(), a.start() + from, length);
            pieces.add(new Piece(owner, item, data == null ? null : data.slice(from, length)));
        }
        return pieces;
    }

    /** Puts the pieces of a read into jobs, in order. A job grows until the request or the answer is full. */
    private static List<List<Piece>> pack(List<Piece> pieces, int pduLength) {
        List<List<Piece>> jobs = new ArrayList<>();
        List<Piece> job = new ArrayList<>();
        int request = Variables.JOB;
        int answer = Variables.READ_ANSWER;
        for (Piece p : pieces) {
            int value = DataItem.HEADER + padded(p.item().valueOctets());
            if (!job.isEmpty() && (job.size() == Variables.MAX_ITEMS || request + Item.OCTETS > pduLength
                    || answer + value > pduLength)) {
                jobs.add(job);
                job = new ArrayList<>();
                request = Variables.JOB;
                answer = Variables.READ_ANSWER;
            }
            job.add(p);
            request += Item.OCTETS;
            answer += value;
        }
        if (!job.isEmpty()) {
            jobs.add(job);
        }
        return jobs;
    }

    /** A job of the short form, and the addresses that it reads. */
    private record RangeJob(List<Integer> owners, RangePlan plan) {
    }

    /** Puts the addresses that the short form can give into jobs. The others stay in {@code usual}. */
    private static List<RangeJob> ranges(List<S7Address> list, ConnectionInfo info, List<Integer> usual) {
        List<RangeJob> jobs = new ArrayList<>();
        List<Integer> owners = new ArrayList<>();
        int count = 0;
        int room = info.pduLength() - Variables.READ_ANSWER - DataItem.HEADER;
        int most = Math.min(Range.MAX_RANGES, (info.pduLength() - Variables.JOB - 4) / Range.LENGTH);
        int answer = 0;
        for (int i = 0; i < list.size(); i++) {
            S7Address a = list.get(i);
            int moreRanges = RangePlan.count(a);
            int more = RangePlan.octets(a) + moreRanges;
            if (!RangePlan.covers(a) || more > room) {
                usual.add(i);
                continue;
            }
            if (count + moreRanges > most || answer + more > room) {
                jobs.add(job(list, owners));
                owners = new ArrayList<>();
                count = 0;
                answer = 0;
            }
            owners.add(i);
            count += moreRanges;
            answer += more;
        }
        if (!owners.isEmpty()) {
            jobs.add(job(list, owners));
        }
        return jobs;
    }

    private static RangeJob job(List<S7Address> list, List<Integer> owners) {
        return new RangeJob(owners, new RangePlan(owners.stream().map(list::get).toList()));
    }

    private static Pdu checked(String what, Pdu answer) {
        if (answer.error() != 0) {
            throw S7ErrorException.ofVariables(what, answer.error());
        }
        return answer;
    }

    /** Gives the result, or the same failure for each address when the connection did not open. */
    private static <T> CompletableFuture<List<T>> each(CompletableFuture<List<T>> all, int count,
            Function<S7Exception, T> failed) {
        return all.exceptionallyCompose(failure -> Core.cause(failure) instanceof S7Exception e
                ? CompletableFuture.completedFuture(Collections.nCopies(count, failed.apply(e)))
                : CompletableFuture.failedFuture(Core.cause(failure)));
    }

    /**
     * Reads variables. A failure of one job is the failure of its variables only.
     *
     * @param addresses the addresses
     * @return the octets of each address or its failure, in order
     */
    public CompletableFuture<List<Octets>> read(List<S7Address> addresses) {
        return retried(addresses, this::readOnce);
    }

    /**
     * Variables that are read again and again.
     *
     * @param addresses the addresses
     * @param maxGap    the most octets between two variables of a block
     * @param maxBlock  the most octets of a block
     */
    public record Plan(List<S7Address> addresses, int maxGap, int maxBlock) {

        /** Copies the list. */
        public Plan {
            addresses = List.copyOf(addresses);
        }
    }

    /** What a client knows about a plan on one connection. */
    private static final class Known {
        final int generation;
        final int forgotten;
        final Set<S7Address> refused = new HashSet<>();
        List<PlanLayout.Block> blocks;

        Known(int generation, int forgotten) {
            this.generation = generation;
            this.forgotten = forgotten;
        }
    }

    /**
     * Reads the variables of a plan in blocks.
     *
     * @param key       the plan of the application; what is known about it ends with it
     * @param plan      its content
     * @param forgotten a number that changes when the refused blocks must be tried again
     * @return as {@link #read(List)}
     */
    public CompletableFuture<List<Octets>> read(Object key, Plan plan, int forgotten) {
        // A repeated read has other addresses: nothing is remembered for them.
        return retried(plan.addresses(), list -> each(session.run(info -> {
            boolean whole = list.size() == plan.addresses().size();
            Known known = whole ? plans.get(key) : null;
            if (known == null || known.generation != session.generation() || known.forgotten != forgotten) {
                known = new Known(session.generation(), forgotten);
                if (whole) {
                    plans.put(key, known);
                }
            }
            if (known.blocks == null) {
                known.blocks = PlanLayout.blocks(list, plan.maxGap(), Math.min(plan.maxBlock(), room(info)),
                        known.refused);
            }
            return readBlocks(list, known, info);
        }), list.size(), Octets::failed));
    }

    private CompletableFuture<List<Octets>> readBlocks(List<S7Address> list, Known known, ConnectionInfo info) {
        List<PlanLayout.Block> blocks = known.blocks;
        return new Reading(blocks.stream().map(PlanLayout.Block::address).toList(), info, session::submit).start()
                .thenCompose(read -> {
                    Octets[] all = new Octets[list.size()];
                    List<Integer> again = new ArrayList<>();
                    S7Exception silent = null;
                    for (int b = 0; b < blocks.size(); b++) {
                        PlanLayout.Block block = blocks.get(b);
                        Octets o = read.get(b);
                        if (block.members().size() > 1 && o.failure() instanceof S7ItemException) {
                            known.refused.add(block.address());
                            known.blocks = null;
                            again.addAll(block.members());
                            continue;
                        }
                        if (o.failure() != null && o.failure().delivery() != Delivery.ANSWERED) {
                            silent = o.failure();
                        }
                        block.members().forEach(i -> all[i] = o.failure() != null ? o
                                : Octets.of(block.slice(list.get(i), o.data()), o.time(), o.message()));
                    }
                    if (again.isEmpty()) {
                        return CompletableFuture.completedFuture(List.of(all));
                    }
                    if (silent != null) { // No other job goes to a CPU that does not answer.
                        Octets failed = Octets.failed(Failures.with(silent, Delivery.UNKNOWN));
                        again.forEach(i -> all[i] = failed);
                        return CompletableFuture.completedFuture(List.of(all));
                    }
                    return new Reading(again.stream().map(list::get).toList(), info, session::submit).start()
                            .thenApply(single -> {
                                for (int i = 0; i < again.size(); i++) {
                                    all[again.get(i)] = single.get(i);
                                }
                                return List.of(all);
                            });
                });
    }

    private CompletableFuture<List<Octets>> retried(List<S7Address> addresses,
            Function<List<S7Address>, CompletableFuture<List<Octets>>> once) {
        CompletableFuture<List<Octets>> first = once.apply(addresses);
        return retry == null ? first : first.thenCompose(results -> {
            List<Integer> lost = IntStream.range(0, results.size())
                    .filter(i -> results.get(i).failure() instanceof ConnectionClosedException).boxed().toList();
            if (lost.isEmpty()) {
                return first;
            }
            retry.run();
            return once.apply(lost.stream().map(addresses::get).toList()).thenApply(again -> {
                List<Octets> merged = new ArrayList<>(results);
                for (int i = 0; i < lost.size(); i++) {
                    Octets o = again.get(i);
                    merged.set(lost.get(i), o.failure() == null ? o : Octets.failed(
                            Failures.afterRetry(results.get(lost.get(i)).failure(), o.failure())));
                }
                return merged;
            });
        });
    }

    /** The most octets of one variable in the answer to a read. */
    private static int room(ConnectionInfo info) {
        return info.pduLength() - Variables.READ_ANSWER - DataItem.HEADER & ~1;
    }

    private CompletableFuture<List<Octets>> readOnce(List<S7Address> addresses) {
        return each(session.run(info -> new Reading(addresses, info, session::submit).start()), addresses.size(), Octets::failed);
    }

    /**
     * One call. It keeps as many jobs open as the CPU permits. After a job without an answer it sends no other job. Loop
     * thread only.
     */
    private final class Reading {
        private final CompletableFuture<List<Octets>> result = new CompletableFuture<>();
        private final List<S7Address> addresses;
        private final Session.Sender sender;
        private final int parallel;
        private final List<List<Piece>> jobs;
        private final List<RangeJob> rangeJobs;
        /** The variables that the short form gave. */
        private final Octets[] ranges;
        /** The answers of the usual jobs. They can arrive in another order. */
        private final List<List<DataItem>> answers = new ArrayList<>();
        /** The failures of the usual jobs. */
        private final S7Exception[] failures;
        /** When the usual jobs were answered, and the numbers of the answers. */
        private final Instant[] times;
        private final int[] numbers;
        /** The reason to send no other job. */
        private S7Exception stop;
        private int next;
        private int open;
        private boolean sending;

        Reading(List<S7Address> list, ConnectionInfo info, Session.Sender sender) {
            this.sender = sender;
            addresses = list;
            parallel = info.parallelJobs();
            List<Piece> pieces = new ArrayList<>();
            ranges = new Octets[list.size()];
            List<Integer> usual = new ArrayList<>();
            if (rangeReads) {
                rangeJobs = ranges(list, info, usual);
            } else {
                rangeJobs = List.of();
                IntStream.range(0, list.size()).forEach(usual::add);
            }
            usual.forEach(i -> pieces.addAll(cut(i, list.get(i), null, room(info))));
            jobs = pack(pieces, info.pduLength());
            failures = new S7Exception[jobs.size()];
            times = new Instant[jobs.size()];
            numbers = new int[jobs.size()];
        }

        CompletableFuture<List<Octets>> start() {
            jobs.forEach(j -> answers.add(null));
            more();
            return result;
        }

        private void more() {
            if (sending) {
                return; // A job that failed at once: the loop below goes on.
            }
            sending = true;
            int all = jobs.size() + rangeJobs.size();
            while (next < all && open < parallel && stop == null) {
                int n = next++;
                open++;
                List<Item> items = n < jobs.size() ? jobs.get(n).stream().map(Piece::item).toList()
                        : List.of(rangeJobs.get(n - jobs.size()).plan().item());
                sender.submit(Variables.read(items)).whenComplete((pdu, failure) -> {
                    open--;
                    ended(n, items, pdu, failure);
                    more();
                });
            }
            sending = false;
            if (stop != null) {
                S7Exception notSent = Failures.with(stop, Delivery.NOT_SENT);
                while (next < all) {
                    failed(next++, notSent);
                }
            }
            if (open == 0 && next == all && !result.isDone()) {
                result.complete(join());
            }
        }

        private void ended(int n, List<Item> items, Pdu pdu, Throwable failure) {
            try {
                if (failure != null) {
                    S7Exception e = (S7Exception) Core.cause(failure);
                    stop = stop == null ? e : stop;
                    failed(n, e);
                } else {
                    answered(n, Variables.readResult(checked("the read", pdu), items));
                }
            } catch (S7Exception e) {
                session.undecoded(e);
                failed(n, e);
            } catch (RuntimeException e) {
                result.completeExceptionally(e);
            }
        }

        private void failed(int n, S7Exception failure) {
            if (n < jobs.size()) {
                failures[n] = failure;
            } else {
                rangeJobs.get(n - jobs.size()).owners().forEach(i -> ranges[i] = Octets.failed(failure));
            }
        }

        private void answered(int n, List<DataItem> items) {
            Instant now = Instant.now();
            int number = nextMessage();
            if (n < jobs.size()) {
                answers.set(n, items);
                times[n] = now;
                numbers[n] = number;
                return;
            }
            RangeJob job = rangeJobs.get(n - jobs.size());
            DataItem item = items.get(0);
            List<Range.Value> values = item.code().success() ? Range.decode(job.plan().ranges(), item.data()) : null;
            for (int i = 0; i < job.owners().size(); i++) {
                int owner = job.owners().get(i);
                ranges[owner] = values == null ? refused(owner, item.code()) : job.plan().octets(i, values, now, number);
            }
        }

        private Octets refused(int owner, ReturnCode code) {
            return Octets.failed(new S7ItemException(addresses.get(owner).toString(), code));
        }

        private List<Octets> join() {
            Octets[] all = ranges.clone();
            Writer[] octets = new Writer[all.length];
            boolean[] sent = new boolean[all.length];
            Instant[] last = new Instant[all.length];
            int[] number = new int[all.length];
            for (int j = 0; j < jobs.size(); j++) {
                for (int i = 0; i < jobs.get(j).size(); i++) {
                    int owner = jobs.get(j).get(i).owner();
                    S7Exception failure = failures[j];
                    sent[owner] |= failure == null || failure.delivery() != Delivery.NOT_SENT;
                    if (all[owner] != null) {
                        continue; // An earlier piece failed.
                    }
                    if (failure != null) {
                        all[owner] = Octets.failed(failure);
                    } else if (!answers.get(j).get(i).code().success()) {
                        all[owner] = refused(owner, answers.get(j).get(i).code());
                    } else {
                        // Pieces from several messages have no number.
                        number[owner] = octets[owner] == null || number[owner] == numbers[j] ? numbers[j] : 0;
                        last[owner] = last[owner] == null || times[j].isAfter(last[owner]) ? times[j] : last[owner];
                        octets[owner] = octets[owner] == null ? new Writer() : octets[owner];
                        octets[owner].octets(answers.get(j).get(i).data());
                    }
                }
            }
            List<Octets> list = new ArrayList<>(all.length);
            for (int i = 0; i < all.length; i++) {
                if (all[i] == null) {
                    list.add(Octets.of(octets[i].data(), last[i], number[i]));
                } else if (sent[i] && all[i].failure().delivery() == Delivery.NOT_SENT) {
                    list.add(Octets.failed(Failures.with(all[i].failure(), Delivery.UNKNOWN)));
                } else {
                    list.add(all[i]);
                }
            }
            return list;
        }
    }

    /**
     * What a write changes for one address.
     *
     * @param address the address
     * @param parts   the octets
     */
    public record Change(S7Address address, List<Values.Part> parts) {

        /** Copies the list. */
        public Change {
            parts = List.copyOf(parts);
        }

        /**
         * Encodes the values.
         *
         * @param address the address
         * @param value   the values
         * @param charset the character set of CHAR and STRING
         * @return the change
         * @throws IllegalArgumentException if they do not go together
         */
        public static Change of(S7Address address, S7Value value, Charset charset) {
            return new Change(address, Values.parts(address, value, charset));
        }
    }

    /**
     * Writes variables, one job after the other. Before it writes a text, it checks the length that the CPU holds. After
     * a job without an answer it sends no other job.
     *
     * @param changes the addresses and their octets
     * @return what happened to each address, in order
     */
    public CompletableFuture<List<Written>> write(List<Change> changes) {
        return each(session.run(info -> new Writing(changes, info, session::submit, splitWrites).start()), changes.size(), e -> new Written(Optional.of(e), 0, 0));
    }

    /**
     * What a write with a read-back did.
     *
     * @param written the write
     * @param octets  what the CPU holds after it, or why that is not known; {@code null} when the write failed
     */
    public record Verified(Written written, Octets octets) {
    }

    /**
     * Writes one address in one message, then reads it. No other job of this client goes between them, and none is
     * repeated.
     *
     * @param change the address and its octets
     * @return what happened; it does not compare
     */
    public CompletableFuture<Verified> writeAndRead(Change change) {
        return session.run(info -> session.exclusively(sender -> new Writing(List.of(change), info, sender, false).start()
                .thenCompose(l -> l.get(0).failure().isPresent()
                        ? CompletableFuture.completedFuture(new Verified(l.get(0), null))
                        : new Reading(List.of(change.address()), info, sender).start()
                                .thenApply(read -> new Verified(l.get(0), read.get(0))))));
    }

    /**
     * Tells whether the CPU holds what a write sent.
     *
     * @param change the write
     * @param octets the octets of the address
     * @return {@code true} if each octet that was sent is there; of a bit, only the bit counts
     */
    public static boolean holds(Change change, S7Data octets) {
        if (isBit(change.address())) {
            return (octets.unsigned(0, 1) & 1) == change.parts().get(0).data().unsigned(0, 1);
        }
        return change.parts().stream().allMatch(p -> octets.slice(p.address().start() - change.address().start(),
                p.data().length()).equals(p.data()));
    }

    private static List<Piece> pieces(int owner, Change change, ConnectionInfo info) {
        int room = info.pduLength() - Variables.JOB - Item.OCTETS - DataItem.HEADER & ~1;
        return change.parts().stream().flatMap(p -> cut(owner, p.address(), p.data(), room).stream()).toList();
    }

    /** The octets of a write job. */
    private static int length(List<Piece> job) {
        return Variables.JOB + job.stream()
                .mapToInt(p -> Item.OCTETS + DataItem.HEADER + padded(p.item().valueOctets())).sum();
    }

    private static boolean fits(List<Piece> job, int pduLength) {
        return job.size() <= Variables.MAX_ITEMS && length(job) <= pduLength;
    }

    /** Puts groups into jobs, in order. A group is never cut. */
    private static List<List<Piece>> together(List<List<Piece>> groups, int pduLength) {
        List<List<Piece>> jobs = new ArrayList<>();
        List<Piece> job = List.of();
        for (List<Piece> group : groups) {
            List<Piece> more = new ArrayList<>(job);
            more.addAll(group);
            if (job.isEmpty() || fits(more, pduLength)) {
                job = more;
            } else {
                jobs.add(job);
                job = group;
            }
        }
        if (!job.isEmpty()) {
            jobs.add(job);
        }
        return jobs;
    }

    /** One call. Loop thread only. */
    private final class Writing {
        private final List<Change> changes;
        private final ConnectionInfo info;
        private final Session.Sender sender;
        private final S7Exception[] failures;
        private final int[] confirmed;
        private final int[] total;
        private final List<List<Piece>> jobs;

        Writing(List<Change> changes, ConnectionInfo info, Session.Sender sender, boolean split) {
            this.sender = sender;
            this.changes = changes;
            this.info = info;
            failures = new S7Exception[changes.size()];
            confirmed = new int[changes.size()];
            total = new int[changes.size()];
            List<List<Piece>> groups = new ArrayList<>();
            for (int i = 0; i < changes.size(); i++) {
                List<Piece> pieces = pieces(i, changes.get(i), info);
                total[i] = pieces.stream().mapToInt(p -> p.data().length()).sum();
                if (fits(pieces, info.pduLength())) {
                    groups.add(pieces);
                } else if (split) {
                    pieces.forEach(p -> groups.add(List.of(p)));
                } else {
                    failures[i] = new OverloadException(SPLIT);
                }
            }
            jobs = together(groups, info.pduLength());
        }

        CompletableFuture<List<Written>> start() {
            return lengths().thenCompose(checked -> writeJobs(0)).thenApply(done -> {
                List<Written> l = new ArrayList<>();
                for (int i = 0; i < failures.length; i++) {
                    l.add(new Written(Optional.ofNullable(failures[i]), confirmed[i], total[i]));
                }
                return l;
            });
        }

        /** The CPU does not answer: nothing else goes. */
        private void stop(S7Exception reason) {
            S7Exception notSent = Failures.with(reason, Delivery.NOT_SENT);
            for (int i = 0; i < failures.length; i++) {
                if (failures[i] == null && confirmed[i] < total[i]) {
                    failures[i] = notSent;
                }
            }
        }

        /**
         * Reads the lengths in front of the texts. A text of another length must not be written: it would change its
         * neighbour.
         */
        private CompletableFuture<Void> lengths() {
            List<Integer> owners = new ArrayList<>();
            List<S7Address> headers = new ArrayList<>();
            for (int i = 0; i < changes.size(); i++) {
                if (failures[i] == null) {
                    for (S7Address header : Values.headers(changes.get(i).address())) {
                        owners.add(i);
                        headers.add(header);
                    }
                }
            }
            if (headers.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            return new Reading(headers, info, sender).start().thenAccept(read -> {
                S7Exception silent = null;
                for (int i = 0; i < read.size(); i++) {
                    int owner = owners.get(i);
                    Octets header = read.get(i);
                    if (header.failure() != null && header.failure().delivery() != Delivery.ANSWERED) {
                        silent = header.failure();
                    }
                    if (failures[owner] == null) {
                        failures[owner] = wrongLength(changes.get(owner).address(), header);
                    }
                }
                if (silent != null) {
                    stop(silent);
                }
            });
        }

        private CompletableFuture<Void> writeJobs(int from) {
            for (int n = from; n < jobs.size(); n++) {
                // The rest of a value whose first part failed is not written.
                List<Piece> job = jobs.get(n).stream().filter(p -> failures[p.owner()] == null).toList();
                if (job.isEmpty()) {
                    continue;
                }
                int after = n + 1;
                return sender.submit(Variables.write(job.stream().map(Piece::item).toList(),
                        job.stream().map(Piece::data).toList())).handle((pdu, failure) -> {
                            ended(job, pdu, failure);
                            return after;
                        }).thenCompose(this::writeJobs);
            }
            return CompletableFuture.completedFuture(null);
        }

        private void ended(List<Piece> job, Pdu pdu, Throwable failure) {
            if (failure != null) {
                S7Exception e = (S7Exception) Core.cause(failure);
                job.forEach(p -> failures[p.owner()] = e);
                stop(e);
                return;
            }
            try {
                List<ReturnCode> answer = Variables.writeResult(checked("the write", pdu), job.size());
                for (int i = 0; i < job.size(); i++) {
                    Piece p = job.get(i);
                    if (answer.get(i).success()) {
                        confirmed[p.owner()] += p.data().length();
                    } else if (failures[p.owner()] == null) {
                        failures[p.owner()] = new S7ItemException(changes.get(p.owner()).address().toString(),
                                answer.get(i));
                    }
                }
            } catch (S7Exception e) {
                session.undecoded(e);
                job.forEach(p -> failures[p.owner()] = e);
            }
        }
    }

    private static S7Exception wrongLength(S7Address a, Octets header) {
        if (header.failure() != null) {
            return header.failure() instanceof S7ItemException e ? new S7ItemException(a.toString(), e.returnCode(),
                    Delivery.NOT_SENT) : Failures.with(header.failure(), Delivery.NOT_SENT);
        }
        try {
            Values.checkHeader(a, header.data());
            return null;
        } catch (TextLengthException e) {
            return e;
        }
    }

    /**
     * Tells whether an address is read as a bit.
     *
     * @param a the address
     * @return {@code true} for one {@link S7Type#BOOL}
     */
    public static boolean isBit(S7Address a) {
        return a.type() == S7Type.BOOL && a.count() == 1;
    }

    /**
     * Decodes the octets that {@link #read} gave.
     *
     * @param a       the address
     * @param d       the octets
     * @param charset the character set of CHAR and STRING
     * @return the value
     */
    public static S7Value decode(S7Address a, S7Data d, Charset charset) {
        return isBit(a) ? Values.bit(d) : Values.decode(a, d, charset);
    }
}

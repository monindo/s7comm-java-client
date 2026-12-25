package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.S7Address;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Variables that an application reads again and again. The client merges neighbours into blocks of octets, so that a read
 * needs fewer messages. Build it once and give it to {@link S7Client#read(ReadPlan)} for each cycle. It has no schedule.
 * {@snippet class=JavadocSnippetsTest region=read-plan}
 *
 * <h2>What the client merges</h2>
 * Variables of the same area and data block become one block if the octets between them are not more than
 * {@link Builder#maxGap(int) maxGap}. The client reads the octets of the gap and drops them. Timers are merged with timers,
 * and counters with counters. The periphery is never merged: there, the width of an access can matter.
 *
 * <p>The blocks fit the message length that the CPU grants. After a new connection with another length, the client makes
 * new blocks. A variable never spans two messages if it fits in one. {@link ReadResult#message()} tells which values come
 * from the same message.
 *
 * <h2>When the CPU refuses a block</h2>
 * The client reads its variables one by one in the same call, so one wrong address does not hide the others. It remembers
 * the refusal until the connection ends, or until {@link #forgetRefusals()}. Each client has its own memory of a plan, and
 * keeps it no longer than the plan.
 *
 * <p>A plan cannot change, and several threads and clients can use it.
 */
public final class ReadPlan {

    /** The most addresses of a plan: {@value}. */
    public static final int MAX_ADDRESSES = 10_000;
    /**
     * The default of {@link Builder#maxGap(int)}, in octets: {@value}. One more variable in a message costs 12 octets in
     * the request and 4 in the answer.
     */
    public static final int DEFAULT_MAX_GAP = 16;

    private static final int LARGEST = 0xFFFF;

    private final List<S7Address> addresses;
    private final int maxGap;
    private final int maxBlock;
    private final AtomicInteger forgotten = new AtomicInteger();

    private ReadPlan(Builder b) {
        addresses = b.addresses;
        maxGap = b.maxGap;
        maxBlock = b.maxBlock;
    }

    /**
     * Makes a plan with the default settings.
     *
     * @param addresses the addresses, {@value #MAX_ADDRESSES} at most
     * @return the plan
     * @throws IllegalArgumentException if there are too many addresses
     */
    public static ReadPlan of(Collection<S7Address> addresses) {
        return builder(addresses).build();
    }

    /**
     * Starts a plan.
     *
     * @param addresses the addresses, {@value #MAX_ADDRESSES} at most
     * @return a builder with the default settings
     * @throws IllegalArgumentException if there are too many addresses
     */
    public static Builder builder(Collection<S7Address> addresses) {
        return new Builder(addresses);
    }

    /** The settings of a plan. */
    public static final class Builder {

        private final List<S7Address> addresses;
        private int maxGap = DEFAULT_MAX_GAP;
        private int maxBlock = LARGEST;

        private Builder(Collection<S7Address> addresses) {
            this.addresses = List.copyOf(addresses);
            if (this.addresses.size() > MAX_ADDRESSES) {
                throw new IllegalArgumentException("a plan has at most " + MAX_ADDRESSES + " addresses: make several plans");
            }
        }

        private static int checked(int octets, int least) {
            if (octets < least || octets > LARGEST) {
                throw new IllegalArgumentException("the number of octets must be " + least + " to " + LARGEST);
            }
            return octets;
        }

        /**
         * Sets the largest gap between two variables of a block. The default is {@value ReadPlan#DEFAULT_MAX_GAP}.
         *
         * @param octets 0 to 65535. With 0, only variables that follow each other or overlap are merged
         * @return this builder
         * @throws IllegalArgumentException if the number is out of range
         */
        public Builder maxGap(int octets) {
            this.maxGap = checked(octets, 0);
            return this;
        }

        /**
         * Sets the largest block. By default, a block is as large as one message of the CPU permits.
         *
         * @param octets 1 to 65535. With 1, only variables in the same octet are merged
         * @return this builder
         * @throws IllegalArgumentException if the number is out of range
         */
        public Builder maxBlock(int octets) {
            this.maxBlock = checked(octets, 1);
            return this;
        }

        /**
         * Makes the plan.
         *
         * @return the plan
         */
        public ReadPlan build() {
            return new ReadPlan(this);
        }
    }

    /**
     * Returns the addresses.
     *
     * @return the addresses, in the order of the results
     */
    public List<S7Address> addresses() {
        return addresses;
    }

    /**
     * Returns the largest gap between two variables of a block.
     *
     * @return the number of octets
     */
    public int maxGap() {
        return maxGap;
    }

    /**
     * Returns the largest block.
     *
     * @return the number of octets; a message of the CPU can permit less
     */
    public int maxBlock() {
        return maxBlock;
    }

    /**
     * Makes each client try the refused blocks again, for example after a change of the program of the CPU. The next read
     * does it.
     */
    public void forgetRefusals() {
        forgotten.incrementAndGet();
    }

    /** A number that changes with each {@link #forgetRefusals()}. */
    int forgotten() {
        return forgotten.get();
    }
}

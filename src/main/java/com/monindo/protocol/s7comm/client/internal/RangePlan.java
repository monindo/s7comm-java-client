package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Area;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ItemException;
import com.monindo.protocol.s7comm.codec.Item;
import com.monindo.protocol.s7comm.codec.Range;
import com.monindo.protocol.s7comm.codec.Writer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Variables of data blocks as the ranges of one address item, and the way back. */
public final class RangePlan {

    /** An even length, so that the parts of a long variable start at the same kind of octet. */
    private static final int PART = Range.MAX_OCTETS - 1;
    private static final int LAST_START = 0xFFFF;

    private final List<S7Address> addresses;
    private final List<Range> ranges = new ArrayList<>();
    /** The first range of each address, and the end. */
    private final int[] first;

    /**
     * The plan for some variables.
     *
     * @param addresses the addresses; {@link #covers} accepts each one
     */
    public RangePlan(List<S7Address> addresses) {
        this.addresses = List.copyOf(addresses);
        first = new int[addresses.size() + 1];
        for (int i = 0; i < addresses.size(); i++) {
            S7Address a = addresses.get(i);
            first[i] = ranges.size();
            int octets = octets(a);
            for (int from = 0; from < octets;) {
                int length = octets - from <= Range.MAX_OCTETS ? octets - from : PART;
                ranges.add(new Range(length, a.dataBlock(), a.start() + from));
                from += length;
            }
        }
        first[addresses.size()] = ranges.size();
    }

    /**
     * Tells whether the short form can give an address.
     *
     * @param a the address
     * @return {@code true} for the first 65536 octets of a data block
     */
    public static boolean covers(S7Address a) {
        return a.area() == S7Area.DATA_BLOCK && a.start() + octets(a) - 1 <= LAST_START;
    }

    /**
     * The octets that an address needs.
     *
     * @param a the address
     * @return the number; a bit takes a whole octet
     */
    static int octets(S7Address a) {
        return VariableService.isBit(a) ? 1 : a.octets();
    }

    /**
     * The number of ranges that an address needs.
     *
     * @param a the address
     * @return the number
     */
    static int count(S7Address a) {
        int octets = octets(a);
        return octets <= Range.MAX_OCTETS ? 1 : 1 + (octets - Range.MAX_OCTETS + PART - 1) / PART;
    }

    /** {@return the ranges, in the order of the addresses} */
    public List<Range> ranges() {
        return List.copyOf(ranges);
    }

    /** {@return the address item} */
    public Item item() {
        return Item.ranges(ranges);
    }

    /**
     * The octets of a variable.
     *
     * @param address the position of its address
     * @param values  one result for each range
     * @param time    when the message came
     * @param message its number
     * @return the octets, or the first refusal
     */
    public VariableService.Octets octets(int address, List<Range.Value> values, Instant time, int message) {
        Writer w = new Writer();
        S7Address a = addresses.get(address);
        for (Range.Value v : values.subList(first[address], first[address + 1])) {
            if (!v.code().success()) {
                return VariableService.Octets.failed(new S7ItemException(a.toString(), v.code()));
            }
            w.octets(v.octets());
        }
        S7Data d = w.data();
        return VariableService.Octets.of(VariableService.isBit(a)
                ? S7Data.of(new byte[] {(byte) (d.unsigned(0, 1) >> a.bit() & 1)}) : d, time, message);
    }
}

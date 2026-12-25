package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Area;
import com.monindo.protocol.s7comm.S7Data;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

/** Puts variables that are near each other into blocks. */
final class PlanLayout {

    /**
     * What one address item reads.
     *
     * @param address the address of the item
     * @param members the positions of the variables in it
     */
    record Block(S7Address address, List<Integer> members) {

        /** Copies the list. */
        Block {
            members = List.copyOf(members);
        }

        /** The octets of a variable from those of the block. */
        S7Data slice(S7Address member, S7Data data) {
            if (members.size() == 1) {
                return data;
            }
            int from = (member.start() - address.start()) * unit(member);
            return VariableService.isBit(member)
                    ? S7Data.of(new byte[] {(byte) (data.unsigned(from, 1) >> member.bit() & 1)})
                    : data.slice(from, member.octets());
        }
    }

    private PlanLayout() {
    }

    /** The octets of one step of the address. */
    private static int unit(S7Address a) {
        return a.area().numbered() ? 2 : 1;
    }

    private static int end(S7Address a) {
        return a.start() + (a.area().numbered() ? a.count() : RangePlan.octets(a));
    }

    /**
     * Makes the blocks.
     *
     * @param list     the variables
     * @param maxGap   the most octets between two of them
     * @param maxBlock the most octets of a block
     * @param refused  the blocks that the CPU does not give
     * @return the blocks; each variable is in one
     */
    static List<Block> blocks(List<S7Address> list, int maxGap, int maxBlock, Set<S7Address> refused) {
        List<Integer> order = new ArrayList<>(IntStream.range(0, list.size()).boxed().toList());
        order.sort(Comparator.comparing((Integer i) -> list.get(i).area()).thenComparing(i -> list.get(i).dataBlock())
                .thenComparing(i -> list.get(i).start()));
        List<Block> blocks = new ArrayList<>();
        List<Integer> members = new ArrayList<>();
        int end = 0;
        for (int i : order) {
            S7Address a = list.get(i);
            if (!members.isEmpty()) {
                S7Address first = list.get(members.get(0));
                int unit = unit(a);
                boolean near = a.area() == first.area() && a.dataBlock() == first.dataBlock()
                        && a.area() != S7Area.PERIPHERY && a.start() - end <= maxGap / unit
                        && (long) (Math.max(end, end(a)) - first.start()) * unit <= maxBlock;
                if (!near) {
                    add(blocks, list, members, end, refused);
                    members = new ArrayList<>();
                }
            }
            end = members.isEmpty() ? end(a) : Math.max(end, end(a));
            members.add(i);
        }
        if (!members.isEmpty()) {
            add(blocks, list, members, end, refused);
        }
        return blocks;
    }

    private static void add(List<Block> blocks, List<S7Address> list, List<Integer> members, int end,
            Set<S7Address> refused) {
        S7Address first = list.get(members.get(0));
        if (members.size() > 1) {
            int length = end - first.start();
            S7Address whole = first.area().numbered()
                    ? new S7Address(first.area(), 0, first.start(), 0, first.type(), 0, length)
                    : S7Address.octets(first.area(), first.dataBlock(), first.start(), length);
            if (!refused.contains(whole)) {
                blocks.add(new Block(whole, members));
                return;
            }
        }
        members.forEach(i -> blocks.add(new Block(list.get(i), List.of(i))));
    }
}

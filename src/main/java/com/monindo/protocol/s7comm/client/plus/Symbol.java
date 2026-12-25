package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.S7Address;
import com.monindo.protocol.s7comm.S7Area;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.S7ValueException;
import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * A variable of the program: one value, or an array of values.
 *
 * <p>It holds no number and no address of the CPU, only the name and the type that the application expects. So an
 * application can store it, and use it for its whole life: the client finds the variable again after a new connection and
 * after a change of the program. If the type is another one then, the request fails with the reason
 * {@link com.monindo.protocol.s7comm.S7SymbolException.Reason#TYPE_CHANGED TYPE_CHANGED}.
 *
 * @param name       the name, for example {@code Tank.level} or {@code Line.motor[2].speed}. A name with other characters
 *                   than letters, digits and {@code _} has quotes.
 * @param type       the data type of a value
 * @param length     the declared length of a {@link S7Type#STRING} or {@link S7Type#WSTRING}, else 0
 * @param dimensions the dimensions of an array in the order of the project, empty for one value
 */
public record Symbol(String name, S7Type type, int length, List<Dimension> dimensions) {

    /**
     * One dimension of an array.
     *
     * @param first the lowest index
     * @param count the number of indexes
     */
    public record Dimension(int first, int count) {
    }

    /**
     * Checks the fields and copies the list.
     *
     * @throws NullPointerException if a field is {@code null}
     */
    public Symbol {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        dimensions = List.copyOf(dimensions);
    }

    /**
     * Returns the number of values.
     *
     * @return the number, 1 for a variable that is not an array
     */
    public int count() {
        return dimensions.stream().mapToInt(Dimension::count).reduce(1, (a, b) -> a * b);
    }

    /**
     * Returns the value of this variable from an exact number. {@link S7Value#asDecimal()} is the way back.
     *
     * @param number the number; the rules are those of
     *               {@link S7Value#of(com.monindo.protocol.s7comm.S7Address, BigDecimal)}
     * @return the value
     * @throws com.monindo.protocol.s7comm.S7ValueException if the variable is an array, a text or a date, or its type cannot
     *                                                      hold the number
     */
    public S7Value value(BigDecimal number) {
        if (!dimensions.isEmpty()) {
            throw new S7ValueException(S7ValueException.Reason.WRONG_KIND, name + " is an array: give all its values");
        }
        return S7Value.of(new S7Address(S7Area.DATA_BLOCK, 1, 0, 0, type, length, 1), number);
    }

    boolean sameType(Symbol other) {
        return type == other.type && length == other.length && dimensions.equals(other.dimensions);
    }

    /**
     * Returns the type as STEP 7 writes it, for example {@code Array[0..9] of INT} or {@code STRING[20]}.
     *
     * @return the text
     */
    public String typeText() {
        String one = type.hasLength() ? type + "[" + length + "]" : type.toString();
        if (dimensions.isEmpty()) {
            return one;
        }
        StringBuilder sb = new StringBuilder("Array[");
        for (Dimension d : dimensions) {
            sb.append(sb.length() > 6 ? ", " : "").append(d.first).append("..").append((long) d.first + d.count - 1);
        }
        return sb.append("] of ").append(one).toString();
    }
}

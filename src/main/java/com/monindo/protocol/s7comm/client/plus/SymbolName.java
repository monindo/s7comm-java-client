package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.plus.SymbolTree;
import java.util.List;

/**
 * The text form of the name of a variable. Use it when an application puts a name together, for example from two fields of
 * a form: a name with a dot or a space needs quotes.
 * {@snippet class=PlusSnippetsTest region=names}
 */
public final class SymbolName {

    private SymbolName() {
    }

    /**
     * Writes one part of a name, with quotes if it needs them.
     *
     * @param part the name of a data block, of a tag or of a member, without quotes and without an index
     * @return the part as it goes into a name
     * @throws IllegalArgumentException if the part is empty
     */
    public static String quote(String part) {
        if (part.isEmpty()) {
            throw new IllegalArgumentException("a part of a name is empty");
        }
        return SymbolTree.quoted(part);
    }

    /**
     * Joins the parts of a name.
     *
     * @param parts the parts, as {@link #quote(String)} takes them
     * @return the name
     * @throws IllegalArgumentException if there is no part, or one is empty
     */
    public static String of(List<String> parts) {
        if (parts.isEmpty()) {
            throw new IllegalArgumentException("a name needs a part");
        }
        return String.join(".", parts.stream().map(SymbolName::quote).toList());
    }

    /**
     * Checks the form of a name, and gives the usual way to write it. It does not ask a CPU.
     *
     * @param name the name, with quotes where the person put them
     * @return the same name, with quotes only where they are necessary
     * @throws S7SymbolException with the reason {@link S7SymbolException.Reason#BAD_NAME} if the text is not a name
     */
    public static String normalize(String name) {
        try {
            return SymbolTree.normalized(name);
        } catch (SymbolTree.NameException e) {
            throw new S7SymbolException(e.reason(), e.getMessage(), Delivery.NOT_SENT);
        }
    }

    /**
     * Cuts a name into its parts. An index stays with its part, as in {@code motor[2]}.
     *
     * @param name the name
     * @return the parts, with quotes only where they are necessary
     * @throws S7SymbolException with the reason {@link S7SymbolException.Reason#BAD_NAME} if the text is not a name
     */
    public static List<String> parse(String name) {
        try {
            return SymbolTree.parts(name);
        } catch (SymbolTree.NameException e) {
            throw new S7SymbolException(e.reason(), e.getMessage(), Delivery.NOT_SENT);
        }
    }
}

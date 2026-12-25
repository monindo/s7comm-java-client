package com.monindo.protocol.s7comm.client.plus;

import java.util.List;

/**
 * Variables that an application reads again and again. Make it once, and use it for each cycle with
 * {@link S7PlusClient#read(SymbolPlan)}.
 * {@snippet class=PlusSnippetsTest region=plan}
 *
 * <p>The client finds the variables once for each program of the CPU. After a new connection or a new program it finds them
 * again by itself. If a variable then has another data type, its result is a failure with the reason
 * {@link com.monindo.protocol.s7comm.S7SymbolException.Reason#TYPE_CHANGED TYPE_CHANGED}.
 *
 * <p>A plan has no schedule and no connection. Several clients can use the same one.
 */
public final class SymbolPlan {

    private final List<Symbol> symbols;

    private SymbolPlan(List<Symbol> symbols) {
        this.symbols = symbols;
    }

    /**
     * Makes a plan.
     *
     * @param symbols the variables, from {@link S7PlusClient#symbol(String)}, {@link S7PlusClient#browse()} or the storage of
     *                the application
     * @return the plan
     */
    public static SymbolPlan of(List<Symbol> symbols) {
        return new SymbolPlan(List.copyOf(symbols));
    }

    /**
     * Returns the variables.
     *
     * @return the variables, in the order of the results
     */
    public List<Symbol> symbols() {
        return List.copyOf(symbols);
    }
}

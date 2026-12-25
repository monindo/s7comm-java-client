package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.OverloadException;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Exception;
import com.monindo.protocol.s7comm.S7SymbolException;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.S7ValueException;
import com.monindo.protocol.s7comm.client.WriteNotVerifiedException;
import com.monindo.protocol.s7comm.client.internal.PlusVariables;
import com.monindo.protocol.s7comm.client.internal.PlusVariables.Outcome;
import com.monindo.protocol.s7comm.client.internal.PlusVariables.Program;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.PlusTypes;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.SymbolTree;
import java.nio.charset.Charset;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;

/** Reads and writes variables by name. Loop thread only. */
final class SymbolService {

    /** What to use of the settings of the client. */
    record Rules(Charset charset, boolean splitWrites, boolean uncheckedWrites) {
    }

    /** A name, and the type that the application expects, or {@code null}. */
    record Wanted(String name, Symbol expected) {

        static Wanted of(String name) {
            return new Wanted(name, null);
        }

        static Wanted of(Symbol symbol) {
            return new Wanted(symbol.name(), symbol);
        }
    }

    /** What a name leads to: a variable, or the reason why not. */
    record Found(Wanted wanted, SymbolTree.Variable variable, S7Exception failure, List<ItemAddress> items) {
    }

    /** What a plan leads to in one program. */
    private record Resolved(Program program, List<Found> found) {
    }

    private final PlusVariables variables;
    private final Rules rules;
    private final Map<SymbolPlan, Resolved> plans = new WeakHashMap<>();

    SymbolService(PlusVariables variables, Rules rules) {
        this.variables = variables;
        this.rules = rules;
    }

    static Symbol symbol(SymbolTree.Variable v) {
        List<Symbol.Dimension> d = new ArrayList<>();
        v.dimensions().forEach(x -> d.add(0, new Symbol.Dimension(x.lower(), (int) x.count())));
        return new Symbol(v.name(), v.type(), v.length(), d);
    }

    static S7SymbolException failure(SymbolTree.NameException e) {
        return new S7SymbolException(e.reason(), e.getMessage(), Delivery.NOT_SENT);
    }

    /** Looks for a name in a program. It never throws. */
    static Found find(Program program, Wanted w) {
        SymbolTree.Variable v;
        try {
            v = program.tree().find(w.name);
        } catch (SymbolTree.NameException e) {
            return new Found(w, null, failure(e), List.of());
        }
        if (w.expected != null && !w.expected.sameType(symbol(v))) {
            return new Found(w, v, new S7SymbolException(S7SymbolException.Reason.TYPE_CHANGED, w.name + " is a "
                    + symbol(v).typeText() + " in the program of the CPU, not a " + w.expected.typeText(),
                    Delivery.NOT_SENT), List.of());
        }
        List<ItemAddress> items = new ArrayList<>(v.count());
        for (int i = 0; i < v.count(); i++) {
            items.add(v.address(i));
        }
        return new Found(w, v, null, items);
    }

    CompletableFuture<List<SymbolResult>> read(List<Wanted> wanted) {
        return variables.program().thenCompose(p -> read(p, wanted.stream().map(w -> find(p, w)).toList(), true));
    }

    CompletableFuture<List<SymbolResult>> read(SymbolPlan plan) {
        return variables.program().thenCompose(p -> {
            Resolved r = plans.get(plan);
            if (r == null || r.program != p) {
                r = new Resolved(p, plan.symbols().stream().map(s -> find(p, Wanted.of(s))).toList());
                plans.put(plan, r);
            }
            return read(p, r.found, true);
        });
    }

    private CompletableFuture<List<SymbolResult>> read(Program p, List<Found> found, boolean again) {
        List<ItemAddress> items = found.stream().flatMap(f -> f.items.stream()).toList();
        return variables.read(items).thenCompose(outcomes -> {
            List<SymbolResult> l = new ArrayList<>();
            List<Integer> suspicious = new ArrayList<>();
            int at = 0;
            for (int i = 0; i < found.size(); i++) {
                Found f = found.get(i);
                List<Outcome> own = outcomes.subList(at, at + f.items.size());
                at += f.items.size();
                l.add(result(f, own));
                if (variables.suspicious(f.items, own)) {
                    suspicious.add(i);
                }
            }
            return suspicious.isEmpty() || !again ? CompletableFuture.completedFuture(List.copyOf(l))
                    : repeat(p, found, l, suspicious);
        });
    }

    /** Asks for the names again. If they changed, reads the variables that the CPU refused once more. */
    private CompletableFuture<List<SymbolResult>> repeat(Program old, List<Found> found, List<SymbolResult> results,
            List<Integer> suspicious) {
        return variables.after(old).thenCompose(now -> now == old ? CompletableFuture.completedFuture(results)
                : read(now, suspicious.stream().map(i -> {
                    Found before = found.get(i);
                    // Another type would surprise the application: it is a failure of this read.
                    return find(now, new Wanted(before.wanted.name, symbol(before.variable)));
                }).toList(), false).thenApply(second -> {
                    for (int i = 0; i < suspicious.size(); i++) {
                        results.set(suspicious.get(i), second.get(i));
                    }
                    return results;
                })).handle((l, failure) -> List.copyOf(results)); // Without the new names, the first failure stays.
    }

    /** The result of one variable from the outcomes of its values. */
    SymbolResult result(Found f, List<Outcome> outcomes) {
        String name = f.wanted.name;
        if (f.failure != null) {
            return SymbolResult.failed(name, null, f.failure, Instant.now());
        }
        List<Object> values = new ArrayList<>(outcomes.size());
        Writer octets = new Writer();
        S7Exception failure = null;
        Outcome last = outcomes.get(0);
        boolean one = true;
        for (Outcome o : outcomes) {
            if (o.value() == null) {
                return SymbolResult.failed(name, null, variables.failure(name, o), o.time());
            }
            if (o.octets() != null) {
                octets.octets(o.octets());
            }
            try {
                values.add(PlusTypes.decode(f.variable.type(), o.value(), rules.charset).elements().get(0));
            } catch (MalformedMessageException e) {
                failure = failure == null ? e : failure;
            }
            one &= o.message() == last.message();
            last = o;
        }
        S7Data data = octets.data();
        return failure != null ? SymbolResult.failed(name, data, failure, last.time())
                : SymbolResult.of(name, data, S7Value.of(f.variable.type(), values), last.time(), one ? last.message() : 0,
                        variables.proven(f.items));
    }

    /** What to write, encoded. */
    private record Change(Found found, List<PlusValue> values) {
    }

    private Change change(Program p, Wanted w, S7Value value) {
        Found f = find(p, w);
        if (f.failure != null) {
            throw f.failure;
        }
        SymbolTree.Variable v = f.variable;
        if (value.type() != v.type() || value.count() != v.count()) {
            throw new S7ValueException(S7ValueException.Reason.WRONG_KIND, w.name + " needs " + symbol(v).typeText() + ", not "
                    + value.count() + " " + value.type());
        }
        if (!rules.uncheckedWrites && !variables.proven(f.items)) {
            throw new S7SymbolException(S7SymbolException.Reason.PROGRAM_NOT_CHECKED, "nothing was written to " + w.name
                    + ": the CPU gives no way to check that its program is still the same; see S7PlusClient.Builder"
                    + " allowUncheckedWrites", Delivery.NOT_SENT);
        }
        return new Change(f, value.elements().stream()
                .map(e -> PlusTypes.encode(v.type(), v.length(), S7Value.of(v.type(), e), rules.charset)).toList());
    }

    CompletableFuture<Void> write(Wanted w, S7Value value) {
        return variables.program().thenCompose(p -> {
            Change c = change(p, w, value);
            if (!rules.splitWrites && !PlusVariables.together(c.found.items, c.values)) {
                throw new OverloadException("nothing was written to " + w.name + ": the value needs several requests; see"
                        + " S7PlusClient.Builder allowSplitWrites");
            }
            return variables.write(w.name, c.found.items, c.values, p);
        });
    }

    CompletableFuture<S7Value> writeVerified(Wanted w, S7Value value) {
        return variables.program().thenCompose(p -> {
            Change c = change(p, w, value);
            Found f = c.found;
            if (!PlusVariables.together(f.items, c.values)) {
                throw new OverloadException("nothing was written to " + w.name
                        + ": a verified write must fit in one request; use write for this value");
            }
            return variables.write(w.name, f.items, c.values, p).thenCompose(x -> variables.readNext(f.items)).thenApply(back -> {
                SymbolResult read = result(f, back);
                List<Object> sent = c.values.stream()
                        .map(v -> PlusTypes.decode(f.variable.type(), v, rules.charset).elements().get(0)).toList();
                if (read.isSuccess() && read.value().elements().equals(sent)) {
                    return read.value();
                }
                Writer octets = new Writer();
                c.values.forEach(v -> octets.octets(v.encoded()));
                throw new WriteNotVerifiedException(w.name, value, octets.data(), read);
            });
        });
    }
}

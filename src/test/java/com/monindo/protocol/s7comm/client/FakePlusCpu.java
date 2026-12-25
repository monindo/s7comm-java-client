package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.CpuIdentity;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7Type;
import com.monindo.protocol.s7comm.S7Value;
import com.monindo.protocol.s7comm.client.plus.S7PlusClient;
import com.monindo.protocol.s7comm.codec.Writer;
import com.monindo.protocol.s7comm.plus.CpuKeyPair;
import com.monindo.protocol.s7comm.plus.FrameTags;
import com.monindo.protocol.s7comm.plus.Identification;
import com.monindo.protocol.s7comm.plus.Ids;
import com.monindo.protocol.s7comm.plus.ItemAddress;
import com.monindo.protocol.s7comm.plus.Legitimation;
import com.monindo.protocol.s7comm.plus.Notification;
import com.monindo.protocol.s7comm.plus.PlusFrames;
import com.monindo.protocol.s7comm.plus.PlusMessage;
import com.monindo.protocol.s7comm.plus.PlusObject;
import com.monindo.protocol.s7comm.plus.PlusRequests;
import com.monindo.protocol.s7comm.plus.PlusTypes;
import com.monindo.protocol.s7comm.plus.PlusValue;
import com.monindo.protocol.s7comm.plus.ReturnValue;
import com.monindo.protocol.s7comm.plus.SessionKeys;
import com.monindo.protocol.s7comm.plus.SymbolChecksum;
import com.monindo.protocol.s7comm.plus.TypeMember;
import com.monindo.protocol.s7comm.wire.PlusWire;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;

/**
 * A scripted S7comm-plus CPU on the loopback, over TLS. It has the data blocks {@code Tank} (1) and {@code Line 1} (2),
 * and the tag {@code Start}. A test can change or suppress any answer.
 */
@SuppressWarnings("exports") // test code: the codec types are those of the module under test
public final class FakePlusCpu implements AutoCloseable {

    public static final String PASSWORD = "secret";
    private static final long SESSION = 0x7000_0001L;
    private static final long CONTAINER = 0x7000_0002L;
    public static final long SUBSCRIPTION = 0x7000_0010L;

    /** The values. */
    public final Map<ItemAddress, PlusValue> values = new ConcurrentHashMap<>();
    public final List<PlusMessage> requests = new CopyOnWriteArrayList<>();
    /** Changes an answer; a null body sends nothing. */
    public volatile BiFunction<PlusMessage, S7Data, S7Data> tamper = (request, answer) -> answer;
    /** Sent before the answer to the next request, once: a whole frame or a part of one. */
    public volatile S7Data before;
    public volatile String device = "1;6ES7 512-1CK01-0AB0;V2.9";
    public volatile long protection;
    public volatile boolean withTls = true;
    /** Without TLS: the key pair for session keys, or {@code null} for sessions without protection. */
    public volatile CpuKeyPair pair;
    /** What the CPU tells about its public key; {@code null} for nothing. */
    public volatile String keyName;
    /** The CPU answers before the password. */
    public volatile int openingCode;
    public final List<SetupFrame> frames = new CopyOnWriteArrayList<>();
    public volatile boolean closeOnRequest;
    private volatile long created;
    private long nextSubscription = SUBSCRIPTION;
    /** The function of the answers, or 0 for that of the request. */
    public volatile int answerFunction;
    public volatile long state = 8;

    /** The version of the frame of a request, and its function. */
    public record SetupFrame(int version, int function) {
    }

    private static final S7Data CHALLENGE = S7Data.ofHex("07".repeat(20));
    private S7Data nextKey;
    private volatile S7Data sessionKey;

    private final ServerSocket server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
    private final List<PlusWire> wires = new CopyOnWriteArrayList<>();
    /** The subscriptions that are open, by number. */
    public final Map<Long, Subscribed> subscriptions = new java.util.concurrent.ConcurrentSkipListMap<>();
    public volatile int credit;
    /** {@code false} for a CPU that gives no checksums. */
    public volatile boolean checksums = true;
    /** The program in which {@code Tank.count} and {@code Tank.spare} changed their places. */
    public volatile boolean swapped;
    /** The attribute flags of the members, without the form of the place. */
    public volatile int flags = 0xAC0;
    /** The type of {@code Tank.spare}. */
    public volatile int spareType = 5;
    /** The error of a variable with a wrong checksum. */
    public volatile long checkError = ReturnValue.SOME_FAILED;
    /** The CPU takes a subscription only if it has fewer open ones. */
    public volatile int mostSubscriptions = 100;

    /** A subscription of a client. */
    public static final class Subscribed {
        public final List<PlusRequests.Reference> references;
        final int counter;
        int tick;

        Subscribed(List<PlusRequests.Reference> references, int counter) {
            this.references = references;
            this.counter = counter;
        }
    }

    private static final S7Data REFUSED_KEY = S7Data.ofHex("7f");

    private TypeMember member(String name, long id, int form, int type, int length, long structure, int... bounds) {
        List<TypeMember.Dimension> d = bounds.length == 0 ? List.of() : List.of(new TypeMember.Dimension(bounds[0], bounds[1]));
        return new TypeMember(name, id, checksums ? SymbolChecksum.member(name, type, d) : 0, type, form << 12 | flags, 0, length, 0, 0, d, d.isEmpty() ? 0 : bounds[1],
                structure);
    }

    public FakePlusCpu() throws IOException {
        put(1, S7Value.real(12.5f), 9);
        put(1, S7Value.int16(-7), 10);
        put(1, S7Value.bool(true), 11);
        put(1, S7Value.int16(55), 15);
        values.put(at(1, 12), PlusTypes.encode(S7Type.STRING, 8, S7Value.of(S7Type.STRING, "water")));
        for (int i = 0; i < 120; i++) {
            put(2, S7Value.int16(i), 9, i);
        }
        put(2, S7Value.int16(1480), 10, 1, 1, 9);
        values.put(at(1, 1), PlusValue.number(PlusValue.RID, 0x9200_0001L));
        values.put(at(2, 1), PlusValue.number(PlusValue.RID, 0x9200_0002L));
        values.put(ItemAddress.of(Ids.MARKERS, List.of(9L)), PlusValue.number(PlusValue.BOOL, 0));
        values.put(ItemAddress.octets(Ids.DATA_BLOCK + 1, 4, 2), PlusValue.blob(S7Data.ofHex("1234")));
        Thread.ofVirtual().start(() -> {
            try {
                while (true) {
                    Socket s = server.accept();
                    Thread.ofVirtual().start(() -> serve(s));
                }
            } catch (IOException e) {
                // End of the test.
            }
        });
    }

    private static ItemAddress at(int block, long... ids) {
        return ItemAddress.of(Ids.DATA_BLOCK + block, java.util.Arrays.stream(ids).boxed().toList());
    }

    private void put(int block, S7Value value, long... ids) {
        values.put(at(block, ids), PlusTypes.encode(value.type(), 0, value));
    }

    public int port() {
        return server.getLocalPort();
    }

    public static String pin() {
        try {
            return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                    .digest(PlusWire.keys().getCertificate("cpu").getEncoded()));
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    /** A builder of a client that trusts this CPU. */
    public S7PlusClient.Builder client() {
        return S7PlusClient.builder("127.0.0.1").port(port()).trustCertificate(pin());
    }

    private void serve(Socket socket) {
        try (PlusWire w = new PlusWire(socket)) {
            wires.add(w);
            nextKey = null;
            w.accept();
            while (true) {
                PlusFrames.Message f = w.message();
                PlusMessage q = PlusMessage.decode(f.open(w.key()));
                sessionKey = w.key();
                requests.add(q);
                frames.add(new SetupFrame(f.version(), q.function()));
                if (closeOnRequest) {
                    return;
                }
                S7Data first = before;
                if (first != null) {
                    before = null;
                    w.octets(first);
                }
                S7Data body = q.function() == Ids.INIT_SSL && !withTls ? null : tamper.apply(q, body(q));
                if (body == REFUSED_KEY) {
                    return;
                }
                if (q.function() == Ids.INIT_SSL && body == null) {
                    return;
                }
                if (body != null && !q.silent()) {
                    PlusMessage a = q.answer(body);
                    synchronized (this) {
                        w.send(f.version(), answerFunction == 0 ? a
                                : new PlusMessage(a.kind(), answerFunction, a.sequence(), 0, 0, body));
                    }
                }
                if (nextKey != null) {
                    w.key(nextKey);
                    nextKey = null;
                }
                if (q.function() == Ids.INIT_SSL) {
                    w.secure(PlusWire.engine(false));
                } else if (q.function() == Ids.CREATE_OBJECT && created != 0) {
                    long id = created;
                    created = 0;
                    publishAll(id);
                }
            }
        } catch (IOException | RuntimeException e) {
            // The client closed the connection, or the test did.
        }
    }

    /** Sends values of the first subscription, by reference. */
    public void publish(long... references) throws IOException {
        long id = subscriptions.keySet().iterator().next();
        publish(id, java.util.Arrays.stream(references).boxed().toList());
    }

    /** Sends all the values of a subscription. */
    public void publishAll(long id) throws IOException {
        publish(id, subscriptions.get(id).references.stream().map(PlusRequests.Reference::reference).toList());
    }

    private void publish(long id, List<Long> references) throws IOException {
        Subscribed s = subscriptions.get(id);
        Map<Long, PlusValue> now = new TreeMap<>();
        List<Long> errors = new ArrayList<>();
        for (PlusRequests.Reference r : s.references) {
            PlusValue v = wrongCheck(r.address()) ? null : value(r.address());
            if (v == null) {
                errors.add(r.reference());
            } else if (references.contains(r.reference())) {
                now.put(r.reference(), v);
            }
        }
        s.tick = s.tick % 255 + 1;
        send(new Notification(s.tick, s.tick, s.counter, now, errors).encode(id));
    }

    /** The value at an address, whatever its checksum. */
    public PlusValue value(ItemAddress a) {
        return values.get(a.withCheck(0));
    }

    /** The value of a direct member of the block {@code Tank}. */
    public PlusValue tank(long id) {
        return value(at(1, id));
    }

    private boolean wrongCheck(ItemAddress a) {
        return a.check() != 0 && a.area() == Ids.DATA_BLOCK + 1
                && tank().stream().noneMatch(m -> a.ids().equals(List.of(m.id())) && SymbolChecksum.item(m.check()) == a.check());
    }

    private List<TypeMember> tank() {
        return List.of(member("level", 9, 8, 8, 0, 0), member("count", swapped ? 15 : 10, 8, 5, 0, 0),
                member("valve", 11, 8, 1, 0, 0), member("name", 12, 9, 19, 8, 0), member("odd", 13, 8, 99, 0, 0),
                member("gone", 14, 8, 5, 0, 0), member("spare", swapped ? 10 : 15, 8, spareType, 0, 0));
    }

    /** Sends a message on the last connection. */
    public synchronized void send(S7Data message) throws IOException {
        PlusWire w = wires.get(wires.size() - 1);
        w.octets(w.key() == null ? PlusFrames.encode(withTls ? PlusFrames.V2 : PlusFrames.V1, message)
                : FrameTags.encode(w.key(), message, 900));
    }

    /** Ends the last connection. */
    public void cut() throws IOException {
        wires.get(wires.size() - 1).close();
    }

    private S7Data body(PlusMessage q) {
        return switch (q.function()) {
            case Ids.INIT_SSL -> S7Data.ofHex("00");
            case Ids.CREATE_OBJECT -> create(q);
            case Ids.GET_MULTI -> read(q);
            case Ids.SET_MULTI -> write(q);
            case Ids.GET_ATTRIBUTE -> attribute(PlusRequests.single(q.body(), false));
            case Ids.SET_VARIABLE -> setAttribute(PlusRequests.single(q.body(), true));
            case Ids.SET_ATTRIBUTE -> sealedPassword(PlusRequests.sealed(q.body()));
            case Ids.DELETE_OBJECT -> {
                subscriptions.remove(q.body().unsigned(0, 4));
                yield S7Data.ofHex("00");
            }
            case Ids.EXPLORE -> explore(q.body().unsigned(0, 4));
            default -> S7Data.ofHex("00");
        };
    }

    private S7Data create(PlusMessage q) {
        if (q.session() == Ids.NO_SESSION) {
            subscriptions.clear();
            nextSubscription = SUBSCRIPTION;
            Map<Long, PlusValue> v = Map.of(Ids.PROJECT_VERSION, PlusValue.number(PlusValue.UDINT, 1), Ids.DEVICE_TEXT,
                    PlusValue.text(device));
            Map<Long, PlusValue> attributes = new TreeMap<>();
            attributes.put(Ids.SESSION_VERSION, PlusValue.struct(Ids.VERSION_STRUCT, v));
            if (!withTls && pair != null) {
                attributes.put(Ids.CHALLENGE, PlusValue.octets(CHALLENGE));
                if (keyName != null) {
                    attributes.put(Ids.NAME, PlusValue.text(keyName));
                }
            }
            S7Data answer = PlusRequests.createdAnswer(List.of(SESSION, CONTAINER), PlusObject.of(SESSION, Ids.CLASS_SESSION,
                    attributes));
            return openingCode == 0 ? answer
                    : new Writer().u8(openingCode).octets(answer.slice(1, answer.length() - 1)).data();
        }
        PlusObject o = PlusRequests.creation(q.body(), true).object();
        PlusValue list = o.attributes().get(Ids.SUBSCRIPTION_ITEMS);
        if (subscriptions.size() >= mostSubscriptions) {
            return PlusRequests.resultAnswer(ReturnValue.TOO_MANY);
        }
        created = nextSubscription++;
        subscriptions.put(created, new Subscribed(PlusRequests.references(list), (int) (list.asNumbers().get(0) >> 16 & 0xFF)));
        credit = (int) o.attributes().get(Ids.CREDIT).asNumber();
        return PlusRequests.createdAnswer(List.of(created), null);
    }

    private S7Data read(PlusMessage q) {
        Map<Integer, PlusValue> found = new TreeMap<>();
        Map<Integer, ReturnValue> errors = new TreeMap<>();
        int item = 0;
        for (ItemAddress a : PlusRequests.asked(q.body(), false).addresses()) {
            item++;
            PlusValue v = value(a);
            if (wrongCheck(a)) {
                errors.put(item, new ReturnValue(checkError));
            } else if (v == null) {
                errors.put(item, new ReturnValue(ReturnValue.NO_VARIABLE));
            } else {
                found.put(item, v);
            }
        }
        return PlusRequests.itemsAnswer(found, errors);
    }

    private S7Data write(PlusMessage q) {
        PlusRequests.Asked a = PlusRequests.asked(q.body(), true);
        if (!withTls && pair != null && a.object() == SESSION) {
            if (a.values().size() == 1) {
                return PlusRequests.itemsAnswer(null, Map.of()); // A client that goes on without a key.
            }
            nextKey = opened(a.values().get(1));
            return nextKey == null ? REFUSED_KEY : PlusRequests.itemsAnswer(null, Map.of());
        }
        Map<Integer, ReturnValue> errors = new TreeMap<>();
        for (int i = 0; i < a.addresses().size() && a.object() == 0; i++) {
            ItemAddress to = a.addresses().get(i);
            if (wrongCheck(to)) {
                errors.put(i + 1, new ReturnValue(checkError));
            } else if (values.replace(to.withCheck(0), a.values().get(i + 1)) == null) {
                errors.put(i + 1, new ReturnValue(ReturnValue.NO_VARIABLE));
            }
        }
        return PlusRequests.itemsAnswer(null, errors);
    }

    private S7Data opened(PlusValue structure) {
        return SessionKeys.open(pair, CHALLENGE, structure.asStruct().members().get(Ids.SECURITY_BOX).asOctets());
    }

    private S7Data sealedPassword(PlusRequests.Single q) {
        if (!SessionKeys.proves(pair, PASSWORD.toCharArray(), CHALLENGE, sessionKey, q.value().asOctets())) {
            return PlusRequests.resultAnswer(0x2605_9900_06A5_0016L); // Code 22, without the bit of an error.
        }
        protection = 0;
        return PlusRequests.resultAnswer(0);
    }

    private S7Data attribute(PlusRequests.Single q) {
        return PlusRequests.singleAnswer(switch ((int) q.attribute()) {
            case (int) Ids.PROTECTION -> PlusValue.number(PlusValue.UDINT, protection);
            case (int) Ids.CHALLENGE -> PlusValue.octets(CHALLENGE);
            case (int) Ids.RECORD_0 -> PlusValue.blob(Identification.encode(new CpuIdentity("6ES7 512-1CK01-0AB0", "2.9.4",
                    "", "", "", "S C-1", "")));
            default -> PlusValue.number(PlusValue.TIMESTAMP, 1_500_000_000L);
        }, sessionKey != null);
    }

    private S7Data setAttribute(PlusRequests.Single q) {
        if (q.attribute() == Ids.SECURITY) {
            nextKey = opened(q.value());
        } else if (q.attribute() == Ids.CREDIT) {
            credit = (int) q.value().asNumber();
        } else if (q.attribute() == Ids.STATE_REQUEST) {
            state = q.value().asNumber() == 1 ? 4 : 8;
        } else if (q.attribute() == Ids.LEGACY_ANSWER) {
            if (!q.value().asOctets().equals(Legitimation.legacy(PASSWORD.toCharArray(), S7Data.ofHex("07".repeat(20))))) {
                return PlusRequests.resultAnswer(ReturnValue.WRONG_PASSWORD);
            }
            protection = 0;
        }
        return PlusRequests.resultAnswer(0);
    }

    private S7Data explore(long object) {
        List<PlusObject> l = new ArrayList<>();
        if (object == Ids.PROGRAM) {
            l.add(PlusObject.of(Ids.PROGRAM, Ids.CLASS_PROGRAM, Map.of(), block(1, "Tank"), block(2, "Line 1"), block(3, "Old")));
        } else if (object == Ids.TYPES) {
            l.add(PlusObject.of(Ids.TYPES, Ids.CLASS_TYPES, Map.of(),
                    type(0x9200_0001L, tank().toArray(TypeMember[]::new)),
                    type(0x9200_0002L, member("counts", 9, 10, 5, 0, 0, 1, 120), member("motor", 10, 13, 17, 0, 7, 1, 2)),
                    type(7, member("speed", 9, 8, 5, 0, 0)),
                    type(Ids.TYPE_MARKERS, member("Start", 9, 8, 1, 0, 0))));
        } else {
            l.add(PlusObject.of(object, Ids.CLASS_CPU_UNIT, Map.of(Ids.STATE, PlusValue.struct(Ids.STATE_STRUCT,
                    Map.of(Ids.STATE_MEMBER, PlusValue.number(PlusValue.DINT, state))))));
        }
        return new Writer().octets(PlusRequests.exploredAnswer(object, 0x10A1, l)).data();
    }

    private static PlusObject block(int number, String name) {
        return PlusObject.of(Ids.DATA_BLOCK + number, Ids.CLASS_DATA_BLOCK, Map.of(Ids.NAME, PlusValue.text(name)));
    }

    private static PlusObject type(long id, TypeMember... members) {
        return new PlusObject(id, Ids.CLASS_TYPE, Map.of(), List.of(members), List.of());
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (PlusWire w : wires) {
            w.close();
        }
    }
}

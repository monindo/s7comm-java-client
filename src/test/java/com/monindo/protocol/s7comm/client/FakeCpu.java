package com.monindo.protocol.s7comm.client;

import com.monindo.protocol.s7comm.ReturnCode;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.codec.Cotp;
import com.monindo.protocol.s7comm.codec.DataItem;
import com.monindo.protocol.s7comm.codec.Item;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.Range;
import com.monindo.protocol.s7comm.codec.Setup;
import com.monindo.protocol.s7comm.codec.UserData;
import com.monindo.protocol.s7comm.codec.Variables;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * A scripted CPU on the loopback. It has data blocks and answers reads and writes; a test gives the other services, and
 * can change or suppress any answer to play a faulty CPU.
 */
@SuppressWarnings("exports") // test code: the codec types are those of the module under test
public final class FakeCpu implements AutoCloseable {

    /** The data blocks, by number. The keys 0x81 to 0x83 with a sign, and 0x1C and 0x1D, are the other areas. */
    public final Map<Integer, byte[]> memory = new ConcurrentHashMap<>(Map.of(1, new byte[5_000], -0x83, new byte[256],
            -0x1D, new byte[512], -0x1C, new byte[512]));
    /** Answers what is not a read or a write; null sends nothing. */
    public volatile Function<Pdu, List<Pdu>> services = job -> List.of(job.answer(0x8104, S7Data.empty(), S7Data.empty()));
    /** Changes the answer to a read, a write or a service. A null result sends nothing. */
    public volatile UnaryOperator<Pdu> tamper = pdu -> pdu;
    /** Changes the packets, TPKT header included, to break the framing. */
    public volatile UnaryOperator<byte[]> wire = octets -> octets;
    /** Changes the answer to the connection request; a null result closes the connection. */
    public volatile UnaryOperator<Cotp> confirm = c -> c;
    /** Changes the grant. */
    public volatile UnaryOperator<Setup> grant = s -> new Setup(Math.min(s.calling(), 2), Math.min(s.called(), 2),
            Math.min(s.pduLength(), 240));
    public volatile boolean closeOnJob;
    public final List<Pdu> jobs = new CopyOnWriteArrayList<>();
    public final List<Cotp.Connect> connects = new CopyOnWriteArrayList<>();

    private final ServerSocket server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();

    public FakeCpu() throws IOException {
        Thread.ofVirtual().start(() -> {
            try {
                while (true) {
                    Socket s = server.accept();
                    s.setTcpNoDelay(true); // Or Linux holds the answers back for tens of milliseconds.
                    sockets.add(s);
                    Thread.ofVirtual().start(() -> serve(s));
                }
            } catch (IOException e) {
                // End of the test.
            }
        });
    }

    public int port() {
        return server.getLocalPort();
    }

    /** A builder of a client of this CPU. It connects again without a delay, because a test plays many failures. */
    public S7Client.Builder client() {
        return S7Client.builder("127.0.0.1").port(port()).reconnectDelay(Duration.ZERO, Duration.ZERO);
    }

    private void serve(Socket socket) {
        try (socket) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            Cotp.Joiner joiner = new Cotp.Joiner(65_535);
            while (true) {
                in.readUnsignedShort();
                S7Data packet = S7Data.of(in.readNBytes(in.readUnsignedShort() - 4));
                switch (Cotp.decode(packet)) {
                    case Cotp.Connect c -> {
                        connects.add(c);
                        Cotp answer = confirm.apply(new Cotp.Connect(true, c.source(), 9, c.tpduSize(), c.calling(),
                                c.called()));
                        if (answer == null) {
                            return;
                        }
                        send(socket, answer.encode());
                    }
                    case Cotp.Data d -> {
                        S7Data message = joiner.add(d);
                        if (message != null && !answer(socket, Pdu.decode(message))) {
                            return;
                        }
                    }
                    case Cotp.Disconnect d -> {
                        return;
                    }
                }
            }
        } catch (IOException e) {
            // The client closed the connection.
        }
    }

    private boolean answer(Socket socket, Pdu job) throws IOException {
        if (job.function() == Pdu.SETUP && job.type() == Pdu.JOB) {
            send(socket, job.answer(0, grant.apply(Setup.decode(job.parameters())).encode(), S7Data.empty()));
            return true;
        }
        jobs.add(job);
        if (closeOnJob) {
            return false;
        }
        List<Pdu> answers = job.type() != Pdu.JOB ? services.apply(job) : switch (job.function()) {
            case Pdu.READ -> List.of(Variables.readAnswer(job, Variables.items(job).stream().map(this::read).toList()));
            case Pdu.WRITE -> List.of(write(job));
            default -> services.apply(job);
        };
        for (Pdu a : answers) {
            Pdu changed = tamper.apply(a);
            if (changed != null) {
                send(socket, changed);
            }
        }
        return true;
    }

    private byte[] area(Item i) {
        return memory.get(i.area() == 0x84 ? i.db() : -i.area());
    }

    private static int offset(Item i) {
        return i.area() < 0x80 ? i.address() * 2 : i.address() / 8;
    }

    /** The octets of a range, or why there are none. */
    public Range.Value range(Range r) {
        byte[] m = memory.get(r.db());
        return m == null ? new Range.Value(ReturnCode.NOT_FOUND, S7Data.empty()) : new Range.Value(ReturnCode.SUCCESS,
                S7Data.of(java.util.Arrays.copyOfRange(m, r.start(), r.start() + r.octets())));
    }

    private DataItem read(Item i) {
        if (!i.ranges().isEmpty()) {
            return DataItem.success(i, Range.encode(i.ranges().stream().map(this::range).toList()));
        }
        byte[] m = area(i);
        if (m == null) {
            return DataItem.failure(ReturnCode.NOT_FOUND);
        }
        if (offset(i) + i.valueOctets() > m.length) {
            return DataItem.failure(ReturnCode.INVALID_ADDRESS);
        }
        if (i.size() == Item.BIT) {
            return DataItem.success(i, S7Data.of(new byte[] {(byte) (m[offset(i)] >> i.address() % 8 & 1)}));
        }
        return DataItem.success(i, S7Data.of(java.util.Arrays.copyOfRange(m, offset(i), offset(i) + i.valueOctets())));
    }

    private Pdu write(Pdu job) {
        List<Item> items = Variables.items(job);
        List<DataItem> values = Variables.values(job, items.size());
        List<ReturnCode> codes = new ArrayList<>();
        for (int n = 0; n < items.size(); n++) {
            Item i = items.get(n);
            byte[] m = area(i);
            if (m == null || offset(i) + i.valueOctets() > m.length) {
                codes.add(m == null ? ReturnCode.NOT_FOUND : ReturnCode.INVALID_ADDRESS);
                continue;
            }
            byte[] v = values.get(n).data().bytes();
            if (i.size() == Item.BIT) {
                int bit = 1 << i.address() % 8;
                m[offset(i)] = (byte) (v[0] != 0 ? m[offset(i)] | bit : m[offset(i)] & ~bit);
            } else {
                System.arraycopy(v, 0, m, offset(i), v.length);
            }
            codes.add(ReturnCode.SUCCESS);
        }
        return Variables.writeAnswer(job, codes);
    }

    private void send(Socket s, Pdu pdu) throws IOException {
        for (S7Data tpdu : Cotp.split(pdu.encode(), 128)) {
            send(s, tpdu);
        }
        send(s, new Cotp.Data(false, S7Data.empty()).encode()); // As STEP 7 does.
    }

    private void send(Socket s, S7Data tpdu) throws IOException {
        byte[] b = new byte[tpdu.length() + 4];
        b[0] = 3;
        b[2] = (byte) (b.length >> 8);
        b[3] = (byte) b.length;
        System.arraycopy(tpdu.bytes(), 0, b, 4, tpdu.length());
        OutputStream out = s.getOutputStream();
        out.write(wire.apply(b));
        out.flush();
    }

    /** Sends a message that nobody asked for to every client. */
    public void push(Pdu pdu) throws IOException {
        for (Socket s : sockets) {
            send(s, pdu);
        }
    }

    /** Answers user data of a group and subfunction with parts of at most {@code size} octets. */
    public static List<Pdu> userData(Pdu request, S7Data answer, int size) {
        UserData u = UserData.decode(request);
        int part = u.sequence();
        int from = part * size;
        int to = Math.min(answer.length(), from + size);
        return List.of(u.answer(part + 1, answer.slice(from, to - from), to < answer.length()).pdu(request.reference()));
    }

    public void closeConnections() throws IOException {
        for (Socket s : sockets) {
            s.close();
        }
        sockets.clear();
    }

    @Override
    public void close() throws IOException {
        server.close();
        closeConnections();
    }
}

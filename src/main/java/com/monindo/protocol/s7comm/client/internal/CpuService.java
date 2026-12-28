package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.BlockType;
import com.monindo.protocol.s7comm.MalformedMessageException;
import com.monindo.protocol.s7comm.S7Data;
import com.monindo.protocol.s7comm.S7ErrorException;
import com.monindo.protocol.s7comm.codec.Blocks;
import com.monindo.protocol.s7comm.codec.Pdu;
import com.monindo.protocol.s7comm.codec.UserData;
import com.monindo.protocol.s7comm.codec.Writer;
import java.util.concurrent.CompletableFuture;

/** The services besides the variables: user data in several parts, the upload of a block, and plain jobs. */
public final class CpuService {

    private static final String TOO_LONG = "the answer is too long; see ClientLimits answerOctets";

    private final Session session;
    private final int maxOctets;

    /**
     * The service of one client.
     *
     * @param session   the connection
     * @param maxOctets the longest answer that is joined
     */
    public CpuService(Session session, int maxOctets) {
        this.session = session;
        this.maxOctets = maxOctets;
    }

    /**
     * Sends a user-data request and joins the parts of the answer.
     *
     * @param what        names the request in a failure
     * @param group       the function group
     * @param subfunction the subfunction
     * @param data        the data of the request
     * @return the data of the answer
     */
    public CompletableFuture<S7Data> ask(String what, int group, int subfunction, S7Data data) {
        return session.run(info -> part(what, UserData.request(group, subfunction, data).pdu(0), new Writer()));
    }

    private CompletableFuture<S7Data> part(String what, Pdu request, Writer joined) {
        return session.submit(request).thenCompose(pdu -> {
            if (pdu.type() != Pdu.USER_DATA) {
                throw new S7ErrorException(what, pdu.error());
            }
            UserData answer = UserData.decode(pdu);
            if (answer.error() != 0) {
                throw new S7ErrorException(what, answer.error());
            }
            append(joined, answer.data(), answer.more());
            return answer.more() ? Session.later(part(what, answer.next(0), joined))
                    : CompletableFuture.completedFuture(joined.data());
        });
    }

    private void append(Writer joined, S7Data part, boolean more) {
        if (joined.size() + part.length() > maxOctets) {
            throw new MalformedMessageException(TOO_LONG);
        }
        if (more && part.length() == 0) {
            throw new MalformedMessageException("a part of the answer is empty"); // It would never end.
        }
        joined.octets(part);
    }

    /**
     * Sends a job whose answer holds no data.
     *
     * @param what names the job in a failure
     * @param job  the job
     * @return the end of the job
     */
    public CompletableFuture<Void> send(String what, Pdu job) {
        return session.run(info -> submit(what, job).thenApply(answer -> null));
    }

    private CompletableFuture<Pdu> submit(String what, Pdu job) {
        return session.submit(job).thenApply(answer -> {
            if (answer.error() != 0) {
                throw new S7ErrorException(what, answer.error());
            }
            return answer;
        });
    }

    /**
     * Reads a block. The upload is ended also after a failure.
     *
     * @param type   the type
     * @param number the number
     * @return the octets of the block
     */
    public CompletableFuture<S7Data> upload(BlockType type, int number) {
        String what = "the upload of " + type + number;
        return session.run(info -> submit(what, Blocks.startUpload(type, number)).thenCompose(answer -> {
            long id = Blocks.started(answer).id();
            return Session.later(uploadPart(what, id, new Writer())).handle((block, failure) -> {
                if (failure != null) {
                    session.undecoded(failure); // Now: the answer to the end of the upload is another message.
                }
                return submit(what, Blocks.upload(Pdu.END_UPLOAD, id)).handle((end, ignored) -> {
                    if (failure != null) {
                        throw new java.util.concurrent.CompletionException(Core.cause(failure));
                    }
                    return block;
                });
            }).thenCompose(ended -> ended);
        }));
    }

    private CompletableFuture<S7Data> uploadPart(String what, long id, Writer joined) {
        return submit(what, Blocks.upload(Pdu.UPLOAD, id)).thenCompose(answer -> {
            Blocks.Part part = Blocks.part(answer);
            append(joined, part.data(), part.more());
            return part.more() ? uploadPart(what, id, joined) : CompletableFuture.completedFuture(joined.data());
        });
    }
}

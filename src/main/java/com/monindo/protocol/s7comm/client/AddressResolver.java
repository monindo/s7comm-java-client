package com.monindo.protocol.s7comm.client;

import java.io.IOException;
import java.net.InetAddress;

/**
 * Chooses the address of each connection. With it, an application applies its own network rules: for example, it refuses an
 * address outside the network of the devices.
 *
 * {@snippet class=JavadocSnippetsTest region=address-resolver}
 *
 * <p>The client calls it for each connection, also after a loss. It connects to the address that this method gives and to
 * no other, so a name that changes its address later cannot go around the rule.
 *
 * <p>The client calls it on a virtual thread, and never two times at the same moment. {@link ClientLimits#connectTimeout()}
 * does not stop it, so do not wait without a limit. The requests that wait still end in time.
 *
 * @see S7Client.Builder#addressResolver(AddressResolver)
 */
@FunctionalInterface
public interface AddressResolver {

    /**
     * Gives the address to connect to, or refuses the connection.
     *
     * @param host the host name or address that the builder got
     * @return the address
     * @throws IOException to refuse: the request that needs the connection fails with a
     *                     {@link com.monindo.protocol.s7comm.ConnectionClosedException}, and this exception is its cause
     */
    InetAddress resolve(String host) throws IOException;
}

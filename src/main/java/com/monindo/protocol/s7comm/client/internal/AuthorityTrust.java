package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.S7CertificateException;
import java.net.Socket;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedTrustManager;

/** The trust of Java in the authorities of a store. It decides nothing itself: it only keeps the certificate of a refusal. */
public final class AuthorityTrust extends X509ExtendedTrustManager {

    private final X509ExtendedTrustManager java;

    /**
     * Wraps the trust manager of a store.
     *
     * @param managers the trust managers that Java made
     */
    public AuthorityTrust(TrustManager... managers) {
        this.java = (X509ExtendedTrustManager) managers[0];
    }

    private static UntrustedCertificate refused(S7CertificateException.Reason reason, X509Certificate[] chain,
            CertificateException why) throws CertificateException {
        UntrustedCertificate e = new UntrustedCertificate(reason, why.getMessage(), chain[0], null);
        e.initCause(why);
        return e;
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
        try {
            java.checkServerTrusted(chain, authType);
        } catch (CertificateException e) {
            throw refused(S7CertificateException.Reason.NOT_SIGNED_BY_AUTHORITY, chain, e);
        }
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
        throw new CertificateException("the client uses no socket of TLS");
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
            throws CertificateException {
        try {
            java.checkServerTrusted(chain, authType, engine);
        } catch (CertificateException e) {
            checkServerTrusted(chain, authType); // Without the host: if this passes, only the name is wrong.
            throw refused(S7CertificateException.Reason.WRONG_HOST, chain, e);
        }
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
        throw new CertificateException("this is a client");
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
        throw new CertificateException("this is a client");
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
            throws CertificateException {
        throw new CertificateException("this is a client");
    }

    @Override
    public X509Certificate[] getAcceptedIssuers() {
        return java.getAcceptedIssuers();
    }
}

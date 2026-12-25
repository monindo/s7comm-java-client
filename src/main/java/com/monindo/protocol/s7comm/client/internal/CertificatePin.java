package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.S7CertificateException;
import com.monindo.protocol.s7comm.S7Data;
import java.net.Socket;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.X509ExtendedTrustManager;

/** Trusts the one certificate whose SHA-256 the user gave. Without a value, it trusts none, and tells what it saw. */
public final class CertificatePin extends X509ExtendedTrustManager {

    private final S7Data expected;

    /**
     * A pin.
     *
     * @param expected the SHA-256 of the certificate, or empty for no certificate
     */
    public CertificatePin(S7Data expected) {
        this.expected = expected;
    }

    /**
     * The SHA-256 of a certificate.
     *
     * @param certificate the certificate
     * @return the hash
     * @throws CertificateException if the certificate cannot be encoded
     */
    public static S7Data hash(X509Certificate certificate) throws CertificateException {
        try {
            return S7Data.of(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
        } catch (GeneralSecurityException e) {
            throw new CertificateException(e);
        }
    }

    private void check(X509Certificate[] chain) throws CertificateException {
        S7Data seen = hash(chain[0]);
        if (!MessageDigest.isEqual(seen.bytes(), expected.bytes())) {
            boolean first = expected.length() == 0;
            throw new UntrustedCertificate(first ? S7CertificateException.Reason.NOT_TRUSTED_YET
                    : S7CertificateException.Reason.ANOTHER_THAN_TRUSTED, (first
                            ? "the certificate of the CPU is not trusted yet"
                            : "the CPU has another certificate than the trusted one") + "; its SHA-256 is " + seen.hex()
                    + ". Compare it with the certificate in the project of the CPU, then see S7PlusClient.Builder"
                    + " trustCertificate", chain[0], first ? null : expected.hex());
        }
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
        check(chain);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) throws CertificateException {
        check(chain);
    }

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
            throws CertificateException {
        check(chain);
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
        return new X509Certificate[0];
    }
}

package com.monindo.protocol.s7comm.client.internal;

import com.monindo.protocol.s7comm.Delivery;
import com.monindo.protocol.s7comm.S7CertificateException;
import java.io.Serial;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;

/** Takes a certificate that nobody trusts out of the TLS engine. */
public final class UntrustedCertificate extends CertificateException {

    @Serial
    private static final long serialVersionUID = 1L;

    /** Why. */
    private final S7CertificateException.Reason reason;
    /** The certificate. */
    private final X509Certificate certificate;
    /** Its hash. */
    private final String sha256;
    /** The hash that was expected, or null. */
    private final String expected;

    UntrustedCertificate(S7CertificateException.Reason reason, String message, X509Certificate certificate,
            String expected) throws CertificateException {
        super(message);
        this.reason = reason;
        this.certificate = certificate;
        this.sha256 = CertificatePin.hash(certificate).hex();
        this.expected = expected;
    }

    /** {@return the failure for the application} */
    S7CertificateException failure() {
        S7CertificateException e = new S7CertificateException(reason, "no TLS session with the CPU: " + getMessage(),
                certificate, sha256, expected, Delivery.NOT_SENT);
        e.initCause(this);
        return e;
    }
}

package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.S7CertificateException;
import com.monindo.protocol.s7comm.client.internal.CertificatePin;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Objects;

/**
 * The certificate that a CPU shows.
 *
 * @param certificate the certificate. Nobody checked its names: do not take them for the truth
 * @param sha256      its SHA-256, in hexadecimal, for {@link S7PlusClient.Builder#trustCertificate(String)}
 * @param notBefore   the start of its validity
 * @param notAfter    the end of its validity. Warn a person before it: a trust store refuses the certificate after it
 */
public record CpuCertificate(X509Certificate certificate, String sha256, Instant notBefore, Instant notAfter) {

    /**
     * Checks the fields.
     *
     * @throws NullPointerException if a field is {@code null}
     */
    public CpuCertificate {
        Objects.requireNonNull(certificate, "certificate");
        Objects.requireNonNull(sha256, "sha256");
        Objects.requireNonNull(notBefore, "notBefore");
        Objects.requireNonNull(notAfter, "notAfter");
    }

    static CpuCertificate of(X509Certificate c) {
        try {
            return new CpuCertificate(c, CertificatePin.hash(c).hex(), c.getNotBefore().toInstant(),
                    c.getNotAfter().toInstant());
        } catch (CertificateException e) {
            throw new IllegalStateException(e);
        }
    }

    static CpuCertificate of(S7CertificateException refused) {
        return of(refused.certificate());
    }
}

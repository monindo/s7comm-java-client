package com.monindo.protocol.s7comm.client.plus;

import com.monindo.protocol.s7comm.SessionSecurity;
import java.util.Objects;
import java.util.Optional;

/**
 * What a CPU tells when a session opens.
 *
 * @param device            the order number and the firmware, for example {@code 1;6ES7 512-1CK01-0AB0;V2.9}. The text
 *                          comes from the CPU, without control characters.
 * @param hasProject        {@code false} if the CPU tells that no project is loaded: it has no variables then
 * @param access            what the session can do
 * @param security          what protects the messages on the network
 * @param tlsVersion        the version of TLS, or an empty text without TLS
 * @param certificate       the certificate of the CPU, or empty without TLS
 */
public record SessionInfo(String device, boolean hasProject, Access access, SessionSecurity security,
        String tlsVersion, Optional<CpuCertificate> certificate) {

    /** What the protection of a CPU leaves to a session. */
    public enum Access {
        /** Everything. */
        FULL,
        /** Read, and what operator panels can do. */
        READ,
        /** What operator panels can do. */
        HMI,
        /** Nothing without a password. */
        NONE,
        /** The CPU does not tell it. */
        UNKNOWN;

        static Access of(int level) {
            return switch (level) {
                case 0, 1 -> FULL;
                case 2 -> READ;
                case 3 -> HMI;
                case 4 -> NONE;
                default -> UNKNOWN;
            };
        }
    }

    /**
     * Checks the fields.
     *
     * @throws NullPointerException if a field is {@code null}
     */
    public SessionInfo {
        Objects.requireNonNull(device, "device");
        Objects.requireNonNull(access, "access");
        Objects.requireNonNull(security, "security");
        Objects.requireNonNull(tlsVersion, "tlsVersion");
        Objects.requireNonNull(certificate, "certificate");
    }

    /**
     * Returns the SHA-256 of the certificate of the CPU.
     *
     * @return the hash in hexadecimal, or an empty text without TLS
     */
    public String certificateSha256() {
        return certificate.map(CpuCertificate::sha256).orElse("");
    }
}

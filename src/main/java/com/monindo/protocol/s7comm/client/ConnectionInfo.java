package com.monindo.protocol.s7comm.client;

/**
 * What the client and the CPU agreed on when the connection opened.
 *
 * @param pduLength    the length of the longest message, in octets
 * @param parallelJobs the number of jobs that can wait for their answer at the same time
 * @param tpduSize     the size of the largest block of the transport layer, in octets
 */
public record ConnectionInfo(int pduLength, int parallelJobs, int tpduSize) {
}

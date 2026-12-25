# Documentation of s7comm-java-client

## Tutorial

- [Read your first values](tutorials/first-values.md): from an empty project to a read and a write.

## How-to guides

- [Find the connection settings](how-to/find-the-connection-settings.md): rack, slot, TSAP, and the settings of the CPU.
- [Control the connection](how-to/control-the-connection.md): the address, the delay after a failure, the state of the CPU.
- [Read and write](how-to/read-and-write.md): one value, several values, arrays and octets.
- [Read by name](how-to/read-by-name.md): variables of an S7-1200 or S7-1500, in optimized data blocks too.
- [Watch values](how-to/watch-values.md): get values when they change.
- [Use the CPU services](how-to/use-cpu-services.md): identity, state, clock, blocks, stop and start.
- [Handle errors](how-to/handle-errors.md): tell the failures apart.
- [Report a protocol anomaly](how-to/report-a-protocol-anomaly.md): log a message that does not decode, and send it.
- [Troubleshoot](how-to/troubleshoot.md): from a symptom to its cause.

## Reference

- [API overview](reference/api-overview.md)
- [Configuration](reference/configuration.md)
- [Supported services](reference/supported-services.md)
- [Error codes](reference/error-codes.md)
- [Compatibility](reference/compatibility.md)
- [Glossary](reference/glossary.md)

The Javadoc describes every class and method.

## Explanation

- [The S7 protocol](explanation/s7comm.md): what happens on the network.
- [The S7comm-plus protocol](explanation/s7comm-plus.md): names, TLS and passwords.
- [Architecture](explanation/architecture.md): how the client works.
- [Security](explanation/security.md): what the client protects, and what it cannot protect.
